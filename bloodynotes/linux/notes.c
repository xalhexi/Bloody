#define _GNU_SOURCE
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <iconv.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define NONE UINT64_MAX
#define DOCS 128
#define BLOCK (64u * 1024u)
#define ADD_BLOCK 2048u
#define ADD_RESERVE (32ull << 30)
#define HEAP_LIMIT (64u * 1024u * 1024u)

#ifndef MAP_NORESERVE
#define MAP_NORESERVE 0
#endif

typedef struct {
    int used, mapped, encoding, crlf;
    uint8_t *orig;
    uint8_t *view;
    uint64_t len;
    uint8_t *add;
    uint64_t add_len, add_cap;
    uint64_t *add_before;
    uint64_t add_blocks, add_room;
    int fd;
    pthread_t thread;
    int has_thread;
    _Atomic int stop, ready;
    uint64_t *before;
    _Atomic int64_t longest, added_longest;
    uint64_t tail, scanned;
    char *source_path;
    char *old;
    uint64_t disk_size;
    struct timespec disk_time;
    struct SaveJob *job;
    pthread_t flusher;
    int has_flusher;
    int printing;
} Doc;

static Doc docs[DOCS];
static uint64_t start_ms;

static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)(ts.tv_nsec / 1000000u);
}

static char *dup_bytes(const uint8_t *s, size_t len) {
    char *p = malloc(len + 1);
    if (!p) return NULL;
    if (len) memcpy(p, s, len);
    p[len] = '\0';
    return p;
}

static char *beside(const char *path, const char *suffix) {
    size_t a = strlen(path), b = strlen(suffix);
    char *p = malloc(a + b + 1);
    if (!p) return NULL;
    memcpy(p, path, a);
    memcpy(p + a, suffix, b);
    p[a + b] = '\0';
    return p;
}

static Doc *get(uint32_t h) {
    return h >= 1 && h <= DOCS && docs[h - 1].used ? &docs[h - 1] : NULL;
}

static uint8_t stage[1u << 17];
static uint32_t stage_len;

uint32_t blood_bn_at(uint32_t i) { return i < stage_len ? stage[i] : 0; }

static uint32_t stage_cstr(const char *s) {
    if (!s) { stage_len = 0; return 0; }
    size_t n = strlen(s);
    if (n > sizeof stage) n = sizeof stage;
    memcpy(stage, s, n);
    stage_len = (uint32_t)n;
    return stage_len;
}

static const uint8_t *source(Doc *d, uint32_t src, uint64_t start, uint64_t *len) {
    uint64_t all = src ? d->add_len : d->len;
    if (start > all) start = all;
    if (*len > all - start) *len = all - start;
    return (src ? d->add : d->orig) + start;
}

uint32_t blood_bn_load(uint32_t h, uint32_t src, uint64_t start, uint64_t len) {
    Doc *d = get(h);
    stage_len = 0;
    if (!d) return 0;
    if (len > sizeof stage) len = sizeof stage;
    const uint8_t *p = source(d, src, start, &len);
    if (len) memcpy(stage, p, (size_t)len);
    return stage_len = (uint32_t)len;
}

static uint64_t count_bytes(const uint8_t *p, uint64_t n) {
    uint64_t c = 0;
    const uint8_t *end = p + n;
    while (p < end) {
        const uint8_t *q = memchr(p, '\n', (size_t)(end - p));
        if (!q) break;
        c++;
        p = q + 1;
    }
    return c;
}

static uint64_t line_cols(const uint8_t *p, uint64_t n) {
    uint64_t c = 0;
    if (n > 65536) return n;
    for (uint64_t i = 0; i < n; i++) c += p[i] == '\t' ? 4 : p[i] >= 32 && (p[i] & 0xC0) != 0x80;
    return c;
}

static void measure(const uint8_t *base, uint64_t *from, uint64_t at, uint64_t to, _Atomic int64_t *best) {
    while (at < to) {
        const uint8_t *q = memchr(base + at, '\n', (size_t)(to - at));
        uint64_t end = q ? (uint64_t)(q - base) : to;
        int64_t cur = atomic_load(best);
        if (end - *from > (uint64_t)cur) {
            uint64_t cols = line_cols(base + *from, end - *from);
            if (cols > (uint64_t)atomic_load(best)) atomic_store(best, (int64_t)cols);
        }
        if (!q) break;
        *from = at = end + 1;
    }
}

static void *index_lines(void *arg) {
    Doc *d = arg;
    uint64_t blocks = d->len / BLOCK + 1, total = 0, line = 0;
    for (uint64_t b = 0; b < blocks && !atomic_load(&d->stop); b++) {
        d->before[b] = total;
        uint64_t at = b * BLOCK, n = d->len - at < BLOCK ? d->len - at : BLOCK;
        total += count_bytes(d->orig + at, n);
        measure(d->orig, &line, at, at + n, &d->longest);
    }
    d->before[blocks] = total;
    if (!atomic_load(&d->stop)) atomic_store(&d->ready, 1);
    return NULL;
}

static uint64_t orig_before(Doc *d, uint64_t at) {
    uint64_t b = at / BLOCK;
    return d->before[b] + count_bytes(d->orig + b * BLOCK, at - b * BLOCK);
}

static uint64_t added_before(Doc *d, uint64_t at) {
    uint64_t b = at / ADD_BLOCK < d->add_blocks ? at / ADD_BLOCK : d->add_blocks;
    uint64_t have = d->add_before ? d->add_before[b] : 0;
    return have + count_bytes(d->add + b * ADD_BLOCK, at - b * ADD_BLOCK);
}

static struct { uint32_t h; uint64_t start, len, count; } counted[256];
static void forget_counts(void) { memset(counted, 0, sizeof counted); }

uint64_t blood_bn_count_nl(uint32_t h, uint32_t src, uint64_t start, uint64_t len) {
    Doc *d = get(h);
    if (!d) return 0;
    const uint8_t *p = source(d, src, start, &len);
    if (src) {
        uint32_t slot = (uint32_t)((start * 31 + len) % 256);
        if (counted[slot].h == h && counted[slot].start == start && counted[slot].len == len && len)
            return counted[slot].count;
        uint64_t n = len <= 2u * ADD_BLOCK ? count_bytes(p, len) : added_before(d, start + len) - added_before(d, start);
        counted[slot].h = h;
        counted[slot].start = start;
        counted[slot].len = len;
        counted[slot].count = n;
        return n;
    }
    if (len <= 4u * 1024u * 1024u) return count_bytes(p, len);
    if (!atomic_load(&d->ready)) return NONE;
    return orig_before(d, start + len) - orig_before(d, start);
}

uint64_t blood_bn_nth_nl(uint32_t h, uint32_t src, uint64_t start, uint64_t len, uint64_t n) {
    Doc *d = get(h);
    if (!d) return NONE;
    const uint8_t *p = source(d, src, start, &len), *q = p, *end = p + len;
    if (src && d->add_blocks && len > 2u * ADD_BLOCK) {
        uint64_t want = added_before(d, start) + n;
        uint64_t lo = start / ADD_BLOCK, hi = (start + len) / ADD_BLOCK;
        if (hi > d->add_blocks) hi = d->add_blocks;
        while (lo < hi) {
            uint64_t mid = (lo + hi + 1) / 2;
            if (d->add_before[mid] <= want) lo = mid; else hi = mid - 1;
        }
        if (lo * ADD_BLOCK > start) {
            q = d->add + lo * ADD_BLOCK;
            n = want - d->add_before[lo];
        }
    }
    if (!src && atomic_load(&d->ready) && len > BLOCK) {
        uint64_t want = orig_before(d, start) + n;
        uint64_t lo = start / BLOCK, hi = (start + len) / BLOCK;
        while (lo < hi) {
            uint64_t mid = (lo + hi + 1) / 2;
            if (d->before[mid] <= want) lo = mid; else hi = mid - 1;
        }
        if (lo * BLOCK > start) {
            q = d->orig + lo * BLOCK;
            n = want - d->before[lo];
        }
    }
    while (q < end) {
        const uint8_t *r = memchr(q, '\n', (size_t)(end - q));
        if (!r) break;
        if (!n) return (uint64_t)(r - p);
        n--;
        q = r + 1;
    }
    return NONE;
}

uint64_t blood_bn_first_nl(uint32_t h, uint32_t src, uint64_t start, uint64_t len) {
    Doc *d = get(h);
    if (!d) return NONE;
    const uint8_t *p = source(d, src, start, &len), *q = memchr(p, '\n', (size_t)len);
    return q ? (uint64_t)(q - p) : NONE;
}

uint64_t blood_bn_last_nl(uint32_t h, uint32_t src, uint64_t start, uint64_t len) {
    Doc *d = get(h);
    if (!d) return NONE;
    const uint8_t *p = source(d, src, start, &len);
    while (len) if (p[--len] == '\n') return len;
    return NONE;
}

uint64_t blood_bn_longest(uint32_t h) {
    Doc *d = get(h);
    if (!d) return 0;
    int64_t a = atomic_load(&d->longest), b = atomic_load(&d->added_longest);
    return (uint64_t)(a > b ? a : b);
}

uint32_t blood_bn_ready(uint32_t h) {
    Doc *d = get(h);
    return !d || atomic_load(&d->ready) ? 1 : 0;
}

static void wait_flush(Doc *d) {
    if (!d->has_flusher) return;
    pthread_join(d->flusher, NULL);
    d->has_flusher = 0;
}

static void stop_index(Doc *d) {
    if (d->has_thread) {
        atomic_store(&d->stop, 1);
        pthread_join(d->thread, NULL);
        d->has_thread = 0;
    }
    atomic_store(&d->stop, 0);
    atomic_store(&d->ready, 0);
}

static void release(Doc *d) {
    stop_index(d);
    if (d->mapped) {
        if (d->view && d->view != MAP_FAILED) {
            size_t map_len = (size_t)(d->len + (uint64_t)(d->orig - d->view));
            if (map_len) munmap(d->view, map_len);
        }
        if (d->fd >= 0) close(d->fd);
    } else {
        free(d->view);
    }
    free(d->before);
    d->view = d->orig = NULL;
    d->before = NULL;
    d->fd = -1;
    d->mapped = 0;
    d->len = 0;
    atomic_store(&d->stop, 0);
    atomic_store(&d->ready, 0);
}

static void finish_job(Doc *d);
static void pasted_gone(uint32_t h);

void blood_bn_close(uint32_t h) {
    Doc *d = get(h);
    if (!d) return;
    if (d->job) finish_job(d);
    release(d);
    wait_flush(d);
    if (d->old) { unlink(d->old); free(d->old); }
    free(d->source_path);
    if (d->add) munmap(d->add, ADD_RESERVE);
    free(d->add_before);
    memset(d, 0, sizeof *d);
    d->fd = -1;
    forget_counts();
    pasted_gone(h);
}

static int valid_utf8(const uint8_t *p, uint64_t n) {
    uint64_t i = 0;
    while (i < n) {
        uint8_t c = p[i];
        int extra = c < 0x80 ? 0 : (c & 0xE0) == 0xC0 && c >= 0xC2 ? 1 : (c & 0xF0) == 0xE0 ? 2 : (c & 0xF8) == 0xF0 && c <= 0xF4 ? 3 : -1;
        if (extra < 0) return 0;
        if (i + (uint64_t)extra >= n) return 1;
        for (int k = 1; k <= extra; k++) if ((p[i + k] & 0xC0) != 0x80) return 0;
        i += (uint64_t)extra + 1;
    }
    return 1;
}

static void stamp(Doc *d, const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) { d->disk_size = NONE; return; }
    d->disk_size = (uint64_t)st.st_size;
    d->disk_time = st.st_mtim;
}

static int put_fd(int fd, const void *p, uint64_t n) {
    const uint8_t *s = p;
    while (n) {
        size_t step = n > (1u << 26) ? (1u << 26) : (size_t)n;
        ssize_t wrote = write(fd, s, step);
        if (wrote < 0) { if (errno == EINTR) continue; return 0; }
        if (!wrote) return 0;
        s += (size_t)wrote;
        n -= (uint64_t)wrote;
    }
    return 1;
}

static int take_fd(int fd, void *p, uint64_t n) {
    uint8_t *s = p;
    while (n) {
        size_t step = n > (1u << 26) ? (1u << 26) : (size_t)n;
        ssize_t got = read(fd, s, step);
        if (got < 0) { if (errno == EINTR) continue; return 0; }
        if (!got) return 0;
        s += (size_t)got;
        n -= (uint64_t)got;
    }
    return 1;
}

#define JOURNAL 0x314A4E42u
#define JOURNAL_END 0x454E4F44u

static int apply_journal(const char *path) {
    char *name = beside(path, ".bnsave");
    if (!name) return 0;
    int j = open(name, O_RDONLY);
    if (j < 0) { free(name); return 1; }
    uint32_t magic = 0, end = 0, count = 0;
    uint64_t length = 0;
    int complete = take_fd(j, &magic, 4) && magic == JOURNAL && take_fd(j, &length, 8) && take_fd(j, &count, 4) &&
        lseek(j, -4, SEEK_END) >= 0 && take_fd(j, &end, 4) && end == JOURNAL_END;
    int ok = 1;
    if (complete) {
        lseek(j, 0, SEEK_SET);
        (void)take_fd(j, &magic, 4); (void)take_fd(j, &length, 8); (void)take_fd(j, &count, 4);
        int f = open(path, O_RDWR);
        ok = f >= 0;
        uint8_t *buf = malloc(1u << 22);
        for (uint32_t i = 0; ok && buf && i < count; i++) {
            uint64_t off = 0, n = 0;
            ok = take_fd(j, &off, 8) && take_fd(j, &n, 8);
            ok = ok && lseek(f, (off_t)off, SEEK_SET) >= 0;
            while (ok && n) {
                uint64_t step = n < (1u << 22) ? n : (1u << 22);
                ok = take_fd(j, buf, step) && put_fd(f, buf, step);
                n -= step;
            }
        }
        free(buf);
        if (ok) {
            struct stat st;
            ok = fstat(f, &st) == 0;
            if (ok && (uint64_t)st.st_size != length) ok = ftruncate(f, (off_t)length) == 0;
            ok = ok && fsync(f) == 0;
        }
        if (f >= 0) close(f);
    }
    close(j);
    if (ok) unlink(name);
    free(name);
    return ok;
}

static void start_index(Doc *d) {
    free(d->before);
    atomic_store(&d->stop, 0);
    atomic_store(&d->ready, 0);
    atomic_store(&d->longest, 0);
    d->before = calloc((size_t)(d->len / BLOCK) + 2, sizeof *d->before);
    if (!d->before) return;
    if (d->len <= 4u * 1024u * 1024u) {
        index_lines(d);
    } else {
        if (pthread_create(&d->thread, NULL, index_lines, d) == 0) d->has_thread = 1;
        else index_lines(d);
    }
}

static int map_original(Doc *d, const char *path) {
    int f = open(path, O_RDONLY);
    if (f < 0) return 0;
    struct stat st;
    if (fstat(f, &st) != 0 || !S_ISREG(st.st_mode)) { close(f); return 0; }
    uint64_t n = (uint64_t)st.st_size;
    uint8_t *bytes = NULL;
    if (n > HEAP_LIMIT) {
        bytes = mmap(NULL, (size_t)n, PROT_READ, MAP_SHARED, f, 0);
        if (bytes == MAP_FAILED) { close(f); return 0; }
        d->mapped = 1;
        d->fd = f;
    } else {
        bytes = malloc((size_t)n + 1);
        uint64_t got = 0;
        while (bytes && got < n) {
            ssize_t step = read(f, bytes + got, (size_t)(n - got));
            if (step < 0) { if (errno == EINTR) continue; break; }
            if (!step) break;
            got += (uint64_t)step;
        }
        close(f);
        if (!bytes) return 0;
        n = got;
        bytes[n] = '\0';
        d->mapped = 0;
        d->fd = -1;
    }
    d->view = d->orig = bytes;
    d->len = n;
    if (n >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF) {
        d->orig += 3;
        d->len -= 3;
    }
    return 1;
}

static int convert_to_utf8(Doc *d, const char *temp) {
    int fd = open(temp, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) return 0;
    const char *from = d->encoding == 2 ? "UTF-16LE" : d->encoding == 3 ? "UTF-16BE" : "CP1252";
    iconv_t cd = iconv_open("UTF-8", from);
    if (cd == (iconv_t)-1) { close(fd); return 0; }
    const uint8_t *p = d->orig + (d->encoding == 4 ? 0 : 2);
    uint64_t left = d->len - (d->encoding == 4 ? 0 : 2);
    const size_t step = 1u << 22;
    char *out = malloc(step * 4 + 16);
    int ok = out != NULL;
    while (ok && left) {
        char *in_ptr = (char *)p;
        size_t in_left = left < step ? (size_t)left : step;
        if (d->encoding == 2 || d->encoding == 3) in_left &= ~(size_t)1;
        if (!in_left) break;
        char *out_ptr = out;
        size_t out_left = step * 4 + 16;
        size_t r = iconv(cd, &in_ptr, &in_left, &out_ptr, &out_left);
        size_t produced = (size_t)(out_ptr - out);
        size_t consumed = (size_t)((uint8_t *)in_ptr - p);
        if (produced) ok = put_fd(fd, out, produced);
        if (r == (size_t)-1 && errno != EINVAL && errno != E2BIG) {
            if (errno == EILSEQ && consumed < left) {
                ok = put_fd(fd, "\xEF\xBF\xBD", 3);
                consumed += (d->encoding == 2 || d->encoding == 3) && left - consumed >= 2 ? 2 : 1;
            } else {
                ok = 0;
            }
        }
        if (!consumed) break;
        p += consumed;
        left -= consumed;
    }
    free(out);
    iconv_close(cd);
    close(fd);
    return ok;
}

static int load_file(Doc *d, const char *path) {
    apply_journal(path);
    if (!map_original(d, path)) return 0;
    free(d->source_path);
    d->source_path = strdup(path);
    stamp(d, path);
    const uint8_t *b = d->view;
    uint64_t size = d->len;
    d->encoding = d->orig != d->view ? 1 : 0;
    if (!d->encoding && size >= 2 && ((b[0] == 0xFF && b[1] == 0xFE) || (b[0] == 0xFE && b[1] == 0xFF)))
        d->encoding = b[0] == 0xFE ? 3 : 2;
    else if (!d->encoding && size) {
        uint64_t part = size < BLOCK ? size : BLOCK;
        if (!valid_utf8(d->orig, d->mapped ? part : size)) d->encoding = 4;
    }
    if (d->encoding >= 2) {
        char temp[] = "/tmp/bnXXXXXX";
        int tmp = mkstemp(temp);
        if (tmp < 0) return 0;
        close(tmp);
        int encoding = d->encoding;
        int ok = convert_to_utf8(d, temp);
        release(d);
        d->len = 0;
        ok = ok && map_original(d, temp);
        d->encoding = encoding;
        if (ok && d->mapped) { free(d->old); d->old = strdup(temp); } else unlink(temp);
        if (!ok) return 0;
    }
    uint64_t look = d->len < BLOCK ? d->len : BLOCK;
    const uint8_t *nl = look ? memchr(d->orig, '\n', (size_t)look) : NULL;
    d->crlf = nl ? (nl > d->orig && nl[-1] == '\r') : 0;
    start_index(d);
    return 1;
}

static uint32_t new_slot(void) {
    if (!start_ms) start_ms = now_ms();
    for (uint32_t i = 0; i < DOCS; i++) if (!docs[i].used) {
        memset(&docs[i], 0, sizeof docs[i]);
        docs[i].used = 1;
        docs[i].crlf = 0;
        docs[i].fd = -1;
        atomic_store(&docs[i].ready, 1);
        return i + 1;
    }
    return 0;
}

uint32_t blood_bn_new(void) { return new_slot(); }

uint32_t blood_bn_open(const uint8_t *path, size_t len) {
    uint32_t h = new_slot();
    if (!h) return 0;
    Doc *d = get(h);
    atomic_store(&d->ready, 0);
    char *p = dup_bytes(path, len);
    int ok = p && load_file(d, p);
    free(p);
    if (!ok) { blood_bn_close(h); return 0; }
    return h;
}

uint64_t blood_bn_len(uint32_t h) { Doc *d = get(h); return d ? d->len : 0; }
uint32_t blood_bn_encoding(uint32_t h) { Doc *d = get(h); return d ? (uint32_t)d->encoding : 0; }
uint32_t blood_bn_crlf(uint32_t h) { Doc *d = get(h); return d ? (uint32_t)d->crlf : 0; }
uint32_t blood_bn_mapped(uint32_t h) { Doc *d = get(h); return d ? (uint32_t)d->mapped : 0; }

static int reserve(Doc *d, uint64_t more) {
    if (d->add_len + more <= d->add_cap) return 1;
    if (more > ADD_RESERVE - d->add_len) return 0;
    if (!d->add) {
        void *p = mmap(NULL, ADD_RESERVE, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (p == MAP_FAILED) return 0;
        d->add = p;
        d->add_cap = ADD_RESERVE;
    }
    return 1;
}

static void index_added(Doc *d) {
    measure(d->add, &d->tail, d->scanned, d->add_len, &d->added_longest);
    d->scanned = d->add_len;
    while ((d->add_blocks + 1) * ADD_BLOCK <= d->add_len) {
        if (d->add_blocks + 2 > d->add_room) {
            uint64_t room = d->add_room ? d->add_room * 2 : 64;
            uint64_t *a = realloc(d->add_before, (size_t)room * sizeof *a);
            if (!a) return;
            if (!d->add_room) a[0] = 0;
            d->add_before = a;
            d->add_room = room;
        }
        uint64_t b = d->add_blocks++;
        d->add_before[b + 1] = d->add_before[b] + count_bytes(d->add + b * ADD_BLOCK, ADD_BLOCK);
    }
}

uint64_t blood_bn_append(uint32_t h, const uint8_t *s, size_t len) {
    Doc *d = get(h);
    if (!d || !reserve(d, len)) return NONE;
    if (len) memcpy(d->add + d->add_len, s, len);
    d->add_len += len;
    index_added(d);
    return d->add_len - len;
}

uint64_t blood_bn_add_len(uint32_t h) { Doc *d = get(h); return d ? d->add_len : 0; }

typedef struct { uint32_t src; uint64_t start, len; } Piece;
static Piece *pieces;
static uint32_t piece_count, piece_cap;

void blood_bn_pieces_clear(void) { piece_count = 0; }
void blood_bn_piece(uint32_t src, uint64_t start, uint64_t len) {
    if (piece_count == piece_cap) {
        uint32_t cap = piece_cap ? piece_cap * 2 : 256;
        Piece *p = realloc(pieces, cap * sizeof *p);
        if (!p) return;
        pieces = p;
        piece_cap = cap;
    }
    pieces[piece_count++] = (Piece){ src, start, len };
}

static uint64_t total_pieces(void) {
    uint64_t n = 0;
    for (uint32_t i = 0; i < piece_count; i++) n += pieces[i].len;
    return n;
}

static void copy_range(Doc *d, uint64_t from, uint64_t n, uint8_t *out) {
    uint64_t at = 0;
    for (uint32_t i = 0; i < piece_count && n; i++) {
        Piece p = pieces[i];
        if (from < at + p.len) {
            uint64_t off = from - at, take = p.len - off < n ? p.len - off : n;
            memcpy(out, (p.src ? d->add : d->orig) + p.start + off, (size_t)take);
            out += take;
            from += take;
            n -= take;
        }
        at += p.len;
    }
}

static void fold(uint8_t *p, size_t n) {
    for (size_t i = 0; i < n; i++) {
        if (p[i] >= 'A' && p[i] <= 'Z') p[i] = (uint8_t)(p[i] + 32);
    }
}

#define CHUNK (1u << 20)
#define F_CASE 1
#define F_WORD 2
#define F_REGEX 4
#define REACH 4096
#define ITEMS 256

typedef struct { uint8_t set[32], kind, wide; int min, max; } Item;
static struct {
    uint8_t text[4096];
    size_t n;
    uint32_t flags;
    Item items[ITEMS];
    int count, ok;
    uint64_t first[4];
} pat;
static uint64_t found_len;
uint64_t blood_bn_found_len(void) { return found_len; }

static void put_byte(uint8_t *set, int c) { set[c >> 3] |= (uint8_t)(1 << (c & 7)); }
static int has_byte(const uint8_t *set, int c) { return (set[c >> 3] >> (c & 7)) & 1; }
static int word_byte(uint8_t c) { return c >= 0x80 || c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'); }

static void both_cases(uint8_t *set) {
    for (int c = 'a'; c <= 'z'; c++) {
        if (has_byte(set, c)) put_byte(set, c - 32);
        if (has_byte(set, c - 32)) put_byte(set, c);
    }
}

static int class_of(uint8_t c, uint8_t *set, uint8_t *wide) {
    int lower = c | 32;
    if (lower != 'd' && lower != 'w' && lower != 's') return 0;
    for (int b = 0; b < 256; b++) {
        int in = lower == 'd' ? b >= '0' && b <= '9' : lower == 'w' ? word_byte((uint8_t)b) : b == ' ' || b == '\t';
        if (c != lower) in = !in && b != '\n' && b != '\r' && (b < 0x80 || b >= 0xC0);
        if (in) put_byte(set, b);
    }
    if (c != lower) *wide = 1;
    return 1;
}

static uint8_t escaped(uint8_t c) { return c == 't' ? '\t' : c == 'r' ? '\r' : c == 'n' ? '\n' : c; }

static int compile(const uint8_t *p, size_t n, int fold_case) {
    pat.count = 0;
    size_t i = 0;
    while (i < n) {
        if (pat.count >= ITEMS) return 0;
        Item *it = &pat.items[pat.count];
        memset(it, 0, sizeof *it);
        it->min = it->max = 1;
        uint8_t c = p[i++];
        if (c == '^') it->kind = 1;
        else if (c == '$') it->kind = 2;
        else if (c == '|') it->kind = 4;
        else if (c == '\\' && i < n && p[i] == 'b') { it->kind = 3; i++; }
        else if (c == '\\') {
            if (i >= n) return 0;
            uint8_t e = p[i++];
            if (!class_of(e, it->set, &it->wide)) put_byte(it->set, escaped(e));
        } else if (c == '.') {
            for (int b = 0; b < 256; b++) if (b != '\n' && b != '\r' && (b < 0x80 || b >= 0xC0)) put_byte(it->set, b);
            it->wide = 1;
        } else if (c == '[') {
            int negate = i < n && p[i] == '^';
            if (negate) i++;
            int any = 0;
            while (i < n && (p[i] != ']' || !any)) {
                any = 1;
                uint8_t a = p[i++];
                if (a == '\\' && i < n) {
                    uint8_t e = p[i++];
                    if (class_of(e, it->set, &it->wide)) continue;
                    a = escaped(e);
                }
                if (i + 1 < n && p[i] == '-' && p[i + 1] != ']') {
                    for (int b = a; b <= p[i + 1]; b++) put_byte(it->set, b);
                    i += 2;
                } else put_byte(it->set, a);
            }
            if (i >= n) return 0;
            i++;
            if (negate) {
                if (fold_case) both_cases(it->set);
                for (int k = 0; k < 32; k++) it->set[k] = (uint8_t)~it->set[k];
                it->set['\n' >> 3] &= (uint8_t)~(1 << ('\n' & 7));
                it->set['\r' >> 3] &= (uint8_t)~(1 << ('\r' & 7));
                for (int b = 0x80; b < 0xC0; b++) it->set[b >> 3] &= (uint8_t)~(1 << (b & 7));
                it->wide = 1;
            }
        } else if (c == '*' || c == '+' || c == '?' || c == '(' || c == ')') {
            return 0;
        } else {
            put_byte(it->set, c);
        }
        if (!it->kind) {
            if (fold_case) both_cases(it->set);
            if (i < n && (p[i] == '*' || p[i] == '+' || p[i] == '?')) {
                it->min = p[i] == '+';
                it->max = p[i] == '?' ? 1 : INT32_MAX;
                i++;
                if (i < n && (p[i] == '*' || p[i] == '+' || p[i] == '?')) return 0;
            }
        }
        pat.count++;
    }
    return pat.count > 0;
}

uint32_t blood_bn_pattern(const uint8_t *needle, size_t n, uint32_t flags) {
    if (n == pat.n && flags == pat.flags && n && !memcmp(needle, pat.text, n)) return (uint32_t)pat.ok;
    pat.ok = 0;
    pat.n = 0;
    pat.flags = flags;
    if (!n || n > sizeof pat.text) return 0;
    if (flags & F_REGEX) {
        pat.ok = compile(needle, n, !(flags & F_CASE));
        memset(pat.first, 0, sizeof pat.first);
        int start = 1;
        for (int i = 0; i < pat.count && pat.ok; i++) {
            Item *it = &pat.items[i];
            if (it->kind == 4) { start = 1; continue; }
            if (!start) continue;
            if (it->kind || !it->min) memset(pat.first, 0xFF, sizeof pat.first);
            else for (int k = 0; k < 4; k++) { uint64_t v; memcpy(&v, it->set + 8 * k, 8); pat.first[k] |= v; }
            start = 0;
        }
    } else {
        pat.ok = 1;
    }
    memcpy(pat.text, needle, n);
    pat.n = n;
    return (uint32_t)pat.ok;
}

static const uint8_t *run(int i, const uint8_t *base, const uint8_t *p, const uint8_t *end, int *budget) {
    for (;;) {
        if (i >= pat.count || pat.items[i].kind == 4) return p;
        if (--*budget < 0) return NULL;
        const Item *it = &pat.items[i];
        if (it->kind == 1) { if (p != base && p[-1] != '\n') return NULL; i++; continue; }
        if (it->kind == 2) { if (p != end && *p != '\n' && *p != '\r') return NULL; i++; continue; }
        if (it->kind == 3) {
            int before = p > base && word_byte(p[-1]), after = p < end && word_byte(*p);
            if (before == after) return NULL;
            i++;
            continue;
        }
        if (it->min == 1 && it->max == 1) {
            if (p >= end || !has_byte(it->set, *p)) return NULL;
            p++;
            if (it->wide) while (p < end && (p[-1] & 0x80) && (*p & 0xC0) == 0x80) p++;
            i++;
            continue;
        }
        const uint8_t *q = p;
        int got = 0;
        while (got < it->max && q < end && has_byte(it->set, *q) && got < REACH) {
            q++;
            if (it->wide) while (q < end && (q[-1] & 0x80) && (*q & 0xC0) == 0x80) q++;
            got++;
        }
        while (got >= it->min) {
            const uint8_t *r = run(i + 1, base, q, end, budget);
            if (r) return r;
            if (!got || *budget < 0) break;
            q--;
            if (it->wide) while (q > p && (*q & 0xC0) == 0x80) q--;
            got--;
        }
        return NULL;
    }
}

static size_t match_in(const uint8_t *buf, size_t size, size_t from, size_t starts, size_t *len) {
    if (!pat.ok) return SIZE_MAX;
    const uint8_t *end = buf + size;
    if (pat.flags & F_REGEX) {
        for (size_t at = from; at < starts; at++) {
            if (!((pat.first[buf[at] >> 6] >> (buf[at] & 63)) & 1)) continue;
            if ((buf[at] & 0xC0) == 0x80) continue;
            int budget = 100000;
            for (int i = 0; i < pat.count; i++) {
                if (i && pat.items[i - 1].kind != 4) continue;
                const uint8_t *r = run(i, buf, buf + at, end, &budget);
                if (r && r > buf + at && (!(pat.flags & F_WORD) || ((at == 0 || !word_byte(buf[at - 1])) && (r == end || !word_byte(*r))))) {
                    *len = (size_t)(r - (buf + at));
                    return at;
                }
            }
        }
        return SIZE_MAX;
    }
    static uint8_t key[4096];
    size_t n = pat.n;
    memcpy(key, pat.text, n);
    if (!(pat.flags & F_CASE)) fold(key, n);
    if (n > size) return SIZE_MAX;
    size_t stop = starts < size - n + 1 ? starts : size - n + 1;
    const uint8_t *p = buf + from;
    while (p < buf + stop && (p = memchr(p, key[0], (size_t)(buf + stop - p)))) {
        size_t at = (size_t)(p - buf);
        if (!memcmp(p, key, n) && (!(pat.flags & F_WORD) || ((at == 0 || !word_byte(buf[at - 1])) && (at + n == size || !word_byte(buf[at + n]))))) {
            *len = n;
            return at;
        }
        p++;
    }
    return SIZE_MAX;
}

static size_t load_chunk(Doc *d, uint8_t *buf, uint64_t at, uint64_t starts, uint64_t all, size_t *lead) {
    *lead = at > 0;
    uint64_t to = at + starts + REACH < all ? at + starts + REACH : all;
    size_t n = (size_t)(to - (at - *lead));
    copy_range(d, at - *lead, n, buf);
    if (!(pat.flags & (F_CASE | F_REGEX))) fold(buf, n);
    return n;
}
#define CHUNK_ROOM (CHUNK + REACH + 8)

uint64_t blood_bn_find(uint32_t h, const uint8_t *needle, size_t n, uint64_t from, uint32_t forward, uint32_t flags) {
    Doc *d = get(h);
    uint64_t all = total_pieces();
    found_len = 0;
    if (!d || !blood_bn_pattern(needle, n, flags) || !all) return NONE;
    static uint8_t *buf;
    if (!buf) buf = malloc(CHUNK_ROOM);
    if (!buf) return NONE;
    uint64_t end = from > all ? all : from;
    for (;;) {
        uint64_t at, starts;
        if (forward) {
            if (from >= all) break;
            at = from;
            starts = all - at < CHUNK ? all - at : CHUNK;
            from += starts;
        } else {
            if (!end) break;
            at = end > CHUNK ? end - CHUNK : 0;
            starts = end - at;
            end = at;
        }
        size_t lead, size = load_chunk(d, buf, at, starts, all, &lead);
        size_t pos = lead, len = 0, best = SIZE_MAX, best_len = 0;
        for (;;) {
            size_t m = match_in(buf, size, pos, lead + (size_t)starts, &len);
            if (m == SIZE_MAX) break;
            best = m;
            best_len = len;
            if (forward) break;
            pos = m + 1;
        }
        if (best != SIZE_MAX) {
            found_len = best_len;
            return at - lead + best;
        }
    }
    return NONE;
}

uint64_t blood_bn_match_in(const uint8_t *bytes, size_t n, uint64_t from) {
    static uint8_t line[1u << 16];
    if (!n || n > sizeof line || from >= n) return NONE;
    memcpy(line, bytes, n);
    if (!(pat.flags & (F_CASE | F_REGEX))) fold(line, n);
    size_t len = 0, m = match_in(line, n, (size_t)from, n, &len);
    if (m == SIZE_MAX) return NONE;
    found_len = len;
    return m;
}

static struct { uint64_t pos, count, before, mark, skip; int done; } tally;
#define TALLY_MOST 1000000

void blood_bn_count_start(uint64_t mark) {
    memset(&tally, 0, sizeof tally);
    tally.mark = mark;
}

uint32_t blood_bn_count_step(uint32_t h, uint32_t ms) {
    Doc *d = get(h);
    uint64_t all = total_pieces();
    static uint8_t *buf;
    if (!buf) buf = malloc(CHUNK_ROOM);
    if (!d || !buf || !pat.ok) return 1;
    uint64_t until = now_ms() + ms;
    while (!tally.done) {
        if (tally.pos >= all || tally.count >= TALLY_MOST) { tally.done = 1; break; }
        uint64_t at = tally.pos, starts = all - at < CHUNK ? all - at : CHUNK;
        size_t lead, size = load_chunk(d, buf, at, starts, all, &lead);
        size_t pos = lead, len = 0;
        if (tally.skip > at) pos += (size_t)(tally.skip - at);
        while (tally.count < TALLY_MOST) {
            size_t m = match_in(buf, size, pos, lead + (size_t)starts, &len);
            if (m == SIZE_MAX) break;
            if (at - lead + m < tally.mark) tally.before++;
            tally.count++;
            pos = m + len;
            tally.skip = at - lead + pos;
        }
        tally.pos = at + starts;
        if (now_ms() >= until) break;
    }
    return (uint32_t)tally.done;
}

static uint64_t shown_rows;
void blood_bn_set_rows(uint64_t rows) { shown_rows = rows; }
uint64_t blood_bn_rows(void) { return shown_rows; }
uint64_t blood_bn_count_total(void) { return tally.count; }
uint64_t blood_bn_count_before(void) { return tally.before; }

typedef struct { const uint8_t *p; uint64_t len; } Span;

typedef struct SaveJob {
    char *target, *temp;
    Span *spans;
    uint32_t count;
    int encoding;
    uint64_t total;
    _Atomic int64_t done;
    _Atomic int state;
    pthread_t thread;
    int ahead;
    _Atomic int cancel;
} SaveJob;

typedef struct { char *target, *aside; } Flush;
static void *flush_job(void *arg) {
    Flush *x = arg;
    int fd = open(x->target, O_WRONLY);
    int ok = fd >= 0 && fsync(fd) == 0;
    if (fd >= 0) close(fd);
    if (ok && x->aside) unlink(x->aside);
    free(x->target);
    free(x->aside);
    free(x);
    return NULL;
}

static void *write_job(void *arg) {
    SaveJob *j = arg;
    int fd = open(j->temp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    int ok = fd >= 0, lost_any = 0;
    if (ok && j->encoding == 1) ok = put_fd(fd, "\xEF\xBB\xBF", 3);
    if (ok && j->encoding == 2) ok = put_fd(fd, "\xFF\xFE", 2);
    if (ok && j->encoding == 3) ok = put_fd(fd, "\xFE\xFF", 2);
    const uint32_t step = 1u << 22;
    if (j->encoding < 2) {
        for (uint32_t i = 0; ok && i < j->count; i++) {
            for (uint64_t at = 0; ok && !atomic_load(&j->cancel) && at < j->spans[i].len; ) {
                uint64_t n = j->spans[i].len - at < step ? j->spans[i].len - at : step;
                ok = put_fd(fd, j->spans[i].p + at, n);
                at += n;
                atomic_fetch_add(&j->done, (int64_t)n);
            }
        }
    } else {
        const char *to = j->encoding == 2 ? "UTF-16LE" : j->encoding == 3 ? "UTF-16BE" : "CP1252";
        iconv_t cd = iconv_open(to, "UTF-8");
        ok = ok && cd != (iconv_t)-1;
        uint8_t *in = malloc(step + 8);
        char *out = malloc((size_t)(step + 8) * 4);
        ok = ok && in && out;
        uint64_t have = 0, at = 0;
        uint32_t i = 0;
        while (ok && !atomic_load(&j->cancel)) {
            while (i < j->count && have < step) {
                uint64_t n = j->spans[i].len - at < step - have ? j->spans[i].len - at : step - have;
                memcpy(in + have, j->spans[i].p + at, (size_t)n);
                have += n;
                at += n;
                if (at == j->spans[i].len) { i++; at = 0; }
            }
            if (!have) break;
            uint64_t n = have;
            if (i < j->count) {
                while (n > 0 && n > have - 4 && (in[n - 1] & 0xC0) == 0x80) n--;
                if (n > 0 && in[n - 1] >= 0xC0) n--;
            }
            char *ip = (char *)in;
            size_t il = (size_t)n;
            char *op = out;
            size_t ol = (size_t)(step + 8) * 4;
            size_t r = iconv(cd, &ip, &il, &op, &ol);
            if (r == (size_t)-1 && errno == EILSEQ) { lost_any = 1; ok = 0; }
            else ok = put_fd(fd, out, (uint64_t)(op - out));
            atomic_fetch_add(&j->done, (int64_t)n);
            memmove(in, in + n, (size_t)(have - n));
            have -= n;
        }
        free(in);
        free(out);
        if (cd != (iconv_t)-1) iconv_close(cd);
    }
    if (fd >= 0) close(fd);
    atomic_store(&j->state, ok ? 1 : lost_any ? 3 : 2);
    return NULL;
}

static void free_job(SaveJob *j) {
    free(j->target);
    free(j->temp);
    free(j->spans);
    free(j);
}

uint32_t blood_bn_save_start(uint32_t h, const uint8_t *path, size_t len, uint32_t encoding, uint32_t ahead) {
    Doc *d = get(h);
    if (!d || d->job) return 0;
    SaveJob *j = calloc(1, sizeof *j);
    if (!j) return 0;
    j->target = dup_bytes(path, len);
    j->temp = j->target ? beside(j->target, ".bloodynotes~") : NULL;
    j->encoding = (int)encoding;
    j->ahead = (int)ahead;
    j->count = piece_count;
    j->spans = calloc((size_t)piece_count + 1, sizeof *j->spans);
    if (!j->temp || !j->spans) { free_job(j); return 0; }
    for (uint32_t i = 0; i < piece_count; i++) {
        j->spans[i] = (Span){ (pieces[i].src ? d->add : d->orig) + pieces[i].start, pieces[i].len };
        j->total += pieces[i].len;
    }
    if (pthread_create(&j->thread, NULL, write_job, j) != 0) { free_job(j); return 0; }
    d->job = j;
    return 1;
}

uint32_t blood_bn_save_progress(uint32_t h) {
    Doc *d = get(h);
    if (!d || !d->job) return 100;
    if (atomic_load(&d->job->state)) return 100;
    int64_t done = atomic_load(&d->job->done);
    uint32_t p = d->job->total ? (uint32_t)((uint64_t)done * 100 / d->job->total) : 0;
    return p > 99 ? 99 : p;
}

static uint32_t end_job(Doc *d) {
    SaveJob *j = d->job;
    pthread_join(j->thread, NULL);
    int st = atomic_load(&j->state);
    uint32_t result = st == 1 ? 0 : st == 3 ? 3 : 2;
    if (!result) {
        static uint32_t serial;
        char suffix[48];
        snprintf(suffix, sizeof suffix, ".bnold%lu-%u", (unsigned long)getpid(), ++serial);
        char *aside = beside(j->target, suffix);
        struct stat sb;
        int exists = stat(j->target, &sb) == 0;
        int ok = exists ? aside && rename(j->target, aside) == 0 : 1;
        if (ok && rename(j->temp, j->target) != 0) {
            ok = 0;
            if (exists) rename(aside, j->target);
        }
        if (!ok) result = 2;
        else {
            if (exists && d->mapped && !d->old && d->source_path && strcmp(d->source_path, j->target) == 0)
                d->old = strdup(aside);
            wait_flush(d);
            Flush *x = calloc(1, sizeof *x);
            if (x) {
                x->target = strdup(j->target);
                x->aside = exists ? strdup(aside) : NULL;
                if (pthread_create(&d->flusher, NULL, flush_job, x) == 0) d->has_flusher = 1;
                else flush_job(x);
            }
            stamp(d, j->target);
            d->encoding = j->encoding;
            if (d->source_path && strcmp(d->source_path, j->target) == 0) { free(d->source_path); d->source_path = NULL; }
        }
        free(aside);
    }
    if (result) unlink(j->temp);
    free_job(j);
    d->job = NULL;
    return result;
}

static void drop_job(Doc *d) {
    SaveJob *j = d->job;
    if (!j) return;
    atomic_store(&j->cancel, 1);
    pthread_join(j->thread, NULL);
    unlink(j->temp);
    free_job(j);
    d->job = NULL;
}

static void finish_job(Doc *d) { if (d->job->ahead) drop_job(d); else end_job(d); }

void blood_bn_save_cancel(uint32_t h) { Doc *d = get(h); if (d) drop_job(d); }
void blood_bn_save_commit(uint32_t h) { Doc *d = get(h); if (d && d->job) d->job->ahead = 0; }
void blood_bn_shutdown(void) { for (uint32_t i = 0; i < DOCS; i++) if (docs[i].used) blood_bn_close(i + 1); }

uint32_t blood_bn_save_finish(uint32_t h) {
    Doc *d = get(h);
    return d && d->job ? end_job(d) : 2;
}

uint32_t blood_bn_rename(uint32_t h, const uint8_t *from, size_t from_len, const uint8_t *to, size_t to_len) {
    Doc *d = get(h);
    if (!d || d->job) return 0;
    char *a = dup_bytes(from, from_len), *b = dup_bytes(to, to_len);
    wait_flush(d);
    int ok = a && b && rename(a, b) == 0;
    if (ok && d->source_path && strcmp(d->source_path, a) == 0) { free(d->source_path); d->source_path = strdup(b); }
    free(a);
    free(b);
    return ok ? 1 : 0;
}

typedef struct { uint64_t at; uint32_t src; uint64_t start, len; } Write;
static Write *writes;
static uint32_t write_count, write_cap;

void blood_bn_writes_clear(void) { write_count = 0; }
void blood_bn_write(uint64_t at, uint32_t src, uint64_t start, uint64_t len) {
    if (write_count == write_cap) {
        uint32_t cap = write_cap ? write_cap * 2 : 256;
        Write *w = realloc(writes, cap * sizeof *w);
        if (!w) return;
        writes = w;
        write_cap = cap;
    }
    writes[write_count++] = (Write){ at, src, start, len };
}

uint32_t blood_bn_unchanged(uint32_t h, const uint8_t *path, size_t len) {
    Doc *d = get(h);
    char *p = dup_bytes(path, len);
    struct stat st;
    uint32_t same = d && p && stat(p, &st) == 0 &&
        (uint64_t)st.st_size == d->disk_size &&
        st.st_mtim.tv_sec == d->disk_time.tv_sec &&
        st.st_mtim.tv_nsec == d->disk_time.tv_nsec;
    free(p);
    return same;
}

uint32_t blood_bn_journal(uint32_t h, const uint8_t *path, size_t len, uint64_t total_len) {
    Doc *d = get(h);
    char *target = dup_bytes(path, len);
    char *name = d && target ? beside(target, ".bnsave") : NULL;
    int ok = name != NULL;
    if (ok) {
        uint64_t bom = d->encoding == 1 ? 3 : 0, length = total_len + bom;
        uint32_t magic = JOURNAL, end = JOURNAL_END;
        int fd = open(name, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        ok = fd >= 0 && put_fd(fd, &magic, 4) && put_fd(fd, &length, 8) && put_fd(fd, &write_count, 4);
        for (uint32_t i = 0; ok && i < write_count; i++) {
            uint64_t at = writes[i].at + bom;
            ok = put_fd(fd, &at, 8) && put_fd(fd, &writes[i].len, 8) &&
                 put_fd(fd, (writes[i].src ? d->add : d->orig) + writes[i].start, writes[i].len);
        }
        ok = ok && put_fd(fd, &end, 4) && fsync(fd) == 0;
        if (fd >= 0) close(fd);
        if (!ok) unlink(name);
    }
    free(name);
    free(target);
    return (uint32_t)ok;
}

uint64_t blood_bn_keep(uint32_t h, uint64_t start, uint64_t len) {
    Doc *d = get(h);
    if (!d || !reserve(d, len)) return NONE;
    const uint8_t *p = source(d, 0, start, &len);
    if (len) memcpy(d->add + d->add_len, p, (size_t)len);
    d->add_len += len;
    index_added(d);
    return d->add_len - len;
}

uint32_t blood_bn_apply(uint32_t h, const uint8_t *path, size_t len, uint32_t ours) {
    Doc *d = get(h);
    char *target = dup_bytes(path, len);
    if (!d || !target) { free(target); return 2; }
    uint64_t now = d->len + (uint64_t)(d->orig - d->view);
    char *journal = beside(target, ".bnsave");
    int j = journal ? open(journal, O_RDONLY) : -1;
    uint32_t head[3] = { 0 };
    ssize_t got = j >= 0 ? read(j, head, 12) : 0;
    if (j >= 0) close(j);
    free(journal);
    int remap = ours && !(got == 12 && (((uint64_t)head[2] << 32) | head[1]) == now);
    if (ours) stop_index(d);
    if (remap) { int encoding = d->encoding, crlf = d->crlf; release(d); d->encoding = encoding; d->crlf = crlf; }
    int ok = apply_journal(target);
    if (ours) {
        if (remap && !map_original(d, target)) ok = 0;
        else start_index(d);
    }
    if (ok) stamp(d, target);
    free(target);
    return ok ? 0 : 2;
}

/* Clipboard via wl-copy/wl-paste (Wayland) or xclip/xsel (X11) */
static int have_cmd(const char *cmd) {
    char buf[128];
    snprintf(buf, sizeof buf, "command -v %s >/dev/null 2>&1", cmd);
    return system(buf) == 0;
}

static uint32_t pasted_doc;
static uint64_t paste_at;
uint64_t blood_bn_paste_start(void) { return paste_at; }
static void pasted_gone(uint32_t h) { if (pasted_doc == h) pasted_doc = 0; }

uint32_t blood_bn_copy(uint32_t h, uint64_t from, uint64_t n) {
    Doc *d = get(h);
    if (!d || !n || n > (512u << 20)) return 0;
    const char *cmd = have_cmd("wl-copy") ? "wl-copy"
                    : have_cmd("xclip")   ? "xclip -selection clipboard"
                    : have_cmd("xsel")    ? "xsel --clipboard --input"
                    : NULL;
    if (!cmd) return 0;
    FILE *fp = popen(cmd, "w");
    if (!fp) return 0;
    uint8_t *buf = malloc(1u << 20);
    if (!buf) { pclose(fp); return 0; }
    int ok = 1;
    uint64_t at = 0;
    while (ok && at < n) {
        uint64_t step = n - at < (1u << 20) ? n - at : (1u << 20);
        copy_range(d, from + at, step, buf);
        ok = fwrite(buf, 1, (size_t)step, fp) == step;
        at += step;
    }
    free(buf);
    return pclose(fp) == 0 && ok ? 1 : 0;
}

uint64_t blood_bn_paste(uint32_t h) {
    Doc *d = get(h);
    if (!d) return 0;
    const char *cmd = have_cmd("wl-paste") ? "wl-paste --no-newline 2>/dev/null"
                    : have_cmd("xclip")    ? "xclip -selection clipboard -o 2>/dev/null"
                    : have_cmd("xsel")     ? "xsel --clipboard --output 2>/dev/null"
                    : NULL;
    if (!cmd) return 0;
    FILE *fp = popen(cmd, "r");
    if (!fp) return 0;
    paste_at = d->add_len;
    uint8_t buf[65536];
    size_t got;
    while ((got = fread(buf, 1, sizeof buf, fp)) > 0) {
        if (!reserve(d, got)) break;
        memcpy(d->add + d->add_len, buf, got);
        d->add_len += got;
    }
    pclose(fp);
    index_added(d);
    pasted_doc = h;
    return d->add_len - paste_at;
}

/* Native dialogs via zenity (GNOME/Zorin/Ubuntu) or kdialog (KDE) */
static uint32_t read_pipe_line(FILE *fp) {
    stage_len = 0;
    if (!fp) return 0;
    size_t n = fread(stage, 1, sizeof stage, fp);
    while (n > 0 && (stage[n - 1] == '\n' || stage[n - 1] == '\r')) n--;
    stage_len = (uint32_t)n;
    return stage_len;
}

uint32_t blood_bn_dialog(uint32_t save, const uint8_t *name, size_t len) {
    stage_len = 0;
    char *fname = dup_bytes(name, len);
    if (!fname) return 0;
    int pfd[2];
    if (pipe(pfd) != 0) { free(fname); return 0; }
    pid_t pid = fork();
    if (pid == 0) {
        close(pfd[0]);
        dup2(pfd[1], STDOUT_FILENO);
        close(pfd[1]);
        if (save) {
            execlp("zenity", "zenity", "--file-selection", "--save", "--confirm-overwrite",
                   "--title=Save As", "--filename", fname, (char *)NULL);
            execlp("kdialog", "kdialog", "--getsavefilename", fname, (char *)NULL);
        } else {
            execlp("zenity", "zenity", "--file-selection", "--title=Open", (char *)NULL);
            execlp("kdialog", "kdialog", "--getopenfilename", (char *)NULL);
        }
        _exit(127);
    }
    close(pfd[1]);
    free(fname);
    if (pid < 0) { close(pfd[0]); return 0; }
    FILE *fp = fdopen(pfd[0], "r");
    uint32_t n = read_pipe_line(fp);
    if (fp) fclose(fp);
    int status = 0;
    waitpid(pid, &status, 0);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) { stage_len = 0; return 0; }
    return n;
}

uint32_t blood_bn_ask(const uint8_t *text, size_t len) {
    char *msg = dup_bytes(text, len);
    if (!msg) return 0;
    int pfd[2];
    if (pipe(pfd) != 0) { free(msg); return 0; }
    pid_t pid = fork();
    if (pid == 0) {
        close(pfd[0]);
        dup2(pfd[1], STDOUT_FILENO);
        close(pfd[1]);
        execlp("zenity", "zenity", "--question", "--title=Bloodynotes",
               "--text", msg, "--ok-label=Save", "--cancel-label=Cancel",
               "--extra-button=Don't Save", (char *)NULL);
        _exit(127);
    }
    close(pfd[1]);
    free(msg);
    if (pid < 0) { close(pfd[0]); return 0; }
    char buf[128] = { 0 };
    ssize_t got = read(pfd[0], buf, sizeof buf - 1);
    close(pfd[0]);
    if (got > 0) buf[got] = '\0';
    int status = 0;
    waitpid(pid, &status, 0);
    if (!WIFEXITED(status)) return 0;
    int code = WEXITSTATUS(status);
    if (code == 0 && got <= 0) return 1;
    if (strstr(buf, "Don't Save") != NULL) return 2;
    return 0;
}

uint32_t blood_bn_stamp(void) {
    time_t t = time(NULL);
    struct tm tm;
    localtime_r(&t, &tm);
    char buf[140];
    strftime(buf, sizeof buf, "%H:%M %Y-%m-%d", &tm);
    return stage_cstr(buf);
}

uint64_t blood_bn_uptime(void) {
    if (!start_ms) start_ms = now_ms();
    return now_ms() - start_ms;
}

/* Window / UI integration hooks (handled natively by Blood pkg/ui on Linux) */
static uint64_t current_host;
void blood_bn_window(uint64_t host) { current_host = host; }
void blood_bn_links_clear(void) {}
void blood_bn_link(uint32_t x0, uint32_t y0, uint32_t x1, uint32_t y1) { (void)x0; (void)y0; (void)x1; (void)y1; }
uint32_t blood_bn_mouse_x(void) { return 0; }
uint32_t blood_bn_mouse_y(void) { return 0; }
uint32_t blood_bn_drops(void) { return 0; }
uint32_t blood_bn_size(void) { return 1100u | (680u << 16); }
uint32_t blood_bn_width(void) { (void)current_host; return 1100u; }
void blood_bn_titlebar(uint32_t strip) { (void)strip; }

uint32_t blood_bn_forward(const uint8_t *paths, size_t len) { (void)paths; (void)len; return 0; }

uint32_t blood_bn_full(const uint8_t *path, size_t len) {
    stage_len = 0;
    char *p = dup_bytes(path, len);
    if (!p) return 0;
    char *resolved = realpath(p, NULL);
    uint32_t n = stage_cstr(resolved ? resolved : p);
    free(resolved);
    free(p);
    return n;
}

void blood_bn_new_window(void) {
    char exe[4096];
    ssize_t n = readlink("/proc/self/exe", exe, sizeof exe - 1);
    if (n <= 0) return;
    exe[n] = '\0';
    pid_t pid = fork();
    if (pid == 0) {
        setsid();
        execl(exe, exe, "--new", (char *)NULL);
        _exit(127);
    }
}

void blood_bn_browse(const uint8_t *url, size_t len) {
    char *u = dup_bytes(url, len);
    if (!u) return;
    if (strncasecmp(u, "http://", 7) == 0 || strncasecmp(u, "https://", 8) == 0 || strncasecmp(u, "mailto:", 7) == 0) {
        pid_t pid = fork();
        if (pid == 0) {
            setsid();
            execlp("xdg-open", "xdg-open", u, (char *)NULL);
            _exit(127);
        }
    }
    free(u);
}

/* Spell check stub (graceful no-op when no native spell service is wired) */
uint32_t blood_bn_spell(const uint8_t *text, size_t len) { (void)text; (void)len; return 0; }
uint32_t blood_bn_wrong(uint32_t i) { (void)i; return 0; }
uint32_t blood_bn_suggest(const uint8_t *word, size_t len) { (void)word; (void)len; stage_len = 0; return 0; }

/* Printing via CUPS `lp` */
void blood_bn_printing(uint32_t h) { Doc *d = get(h); if (d) d->printing = 1; }
uint32_t blood_bn_print(const uint8_t *title, size_t len) {
    uint64_t n = total_pieces();
    Doc *d = NULL;
    for (int i = 0; i < DOCS; i++) if (docs[i].used && docs[i].printing) d = &docs[i];
    if (!d) return 2;
    d->printing = 0;
    if (n > (16u << 20)) return 1;
    if (!have_cmd("lp")) return 2;
    char tmpl[] = "/tmp/bnprintXXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) return 2;
    uint8_t *buf = malloc(1u << 20);
    int ok = buf != NULL;
    for (uint64_t at = 0; ok && at < n; ) {
        uint64_t step = n - at < (1u << 20) ? n - at : (1u << 20);
        copy_range(d, at, step, buf);
        ok = put_fd(fd, buf, step);
        at += step;
    }
    free(buf);
    close(fd);
    if (ok) {
        char *t = dup_bytes(title, len);
        pid_t pid = fork();
        if (pid == 0) {
            execlp("lp", "lp", "-t", t ? t : "Bloodynotes", tmpl, (char *)NULL);
            _exit(127);
        }
        int status = 0;
        if (pid > 0) waitpid(pid, &status, 0);
        ok = pid > 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0;
        free(t);
    }
    unlink(tmpl);
    return ok ? 0 : 2;
}

/* Themes (matches Bloodyfiles palettes: Ember, Crimson, Graphite, Midnight, Forest) */
static const uint32_t shades[][6] = {
    { 0x120809, 0x201B1C, 0x120809, 0x202020, 0x171B24, 0x171E1A },
    { 0x190B0D, 0x1A1718, 0x190B0D, 0x191919, 0x12151D, 0x121813 },
    { 0x35191D, 0x312C2D, 0x35191D, 0x2E2E2E, 0x2A3040, 0x29352C },
    { 0x482228, 0x3F393A, 0x482228, 0x3D3D3D, 0x3A4256, 0x39493D },
    { 0x24121A, 0x2B2627, 0x24121A, 0x2B2B2B, 0x202532, 0x202A23 },
    { 0x2E1519, 0x2E292A, 0x2E1519, 0x2D2D2D, 0x232939, 0x232D26 },
    { 0x27110F, 0x302A2B, 0x27110F, 0x2F2F2F, 0x252C3C, 0x25302A },
    { 0x3A181D, 0x403537, 0x3A181D, 0x3D3D3D, 0x2F3A55, 0x304437 },
    { 0xF4E9E7, 0xF3F1F1, 0xF4E9E7, 0xF2F2F2, 0xECF0F8, 0xECF4EE },
    { 0xC3ABAA, 0xC4BEBF, 0xC3ABAA, 0xC0C0C0, 0xB4BDD0, 0xB3C4B8 },
    { 0x8C6E70, 0x928B8C, 0x8C6E70, 0x8C8C8C, 0x7F89A0, 0x7D9184 },
    { 0x5C4244, 0x625C5D, 0x5C4244, 0x5E5E5E, 0x50586B, 0x4F5F54 },
    { 0xF0525B, 0xE0626B, 0xF0525B, 0xB0B0B0, 0x6B9BFF, 0x5CC98A },
    { 0xFF3B3B, 0xE0626B, 0xFF3B3B, 0xC8C8C8, 0x6B9BFF, 0x5CC98A },
    { 0x6E4A50, 0x6A5C5E, 0x6E4A50, 0x606060, 0x4C5878, 0x4A604F },
    { 0x7A1F29, 0x6A3238, 0x7A1F29, 0x4A4A4A, 0x2C4A86, 0x27603F },
    { 0x4E2A14, 0x4A3320, 0x4E2A14, 0x4E4320, 0x4E4320, 0x4E4320 },
    { 0x1B0D10, 0x242021, 0x1B0D10, 0x252525, 0x1B1F2A, 0x1A231D },
    { 0x6A333B, 0x5A5254, 0x6A333B, 0x5A5A5A, 0x4C5878, 0x4A604F },
};
static uint32_t theme;
static uint64_t theme_looked;

void blood_bn_theme_look(void) {
    uint64_t now = now_ms();
    if (theme_looked && now - theme_looked < 500) return;
    theme_looked = now;
    const char *xdg = getenv("XDG_CONFIG_HOME");
    const char *home = getenv("HOME");
    char path[4096];
    if (xdg && *xdg) snprintf(path, sizeof path, "%s/bloodyfiles/settings.ini", xdg);
    else if (home && *home) snprintf(path, sizeof path, "%s/.config/bloodyfiles/settings.ini", home);
    else return;
    int fd = open(path, O_RDONLY);
    if (fd < 0) return;
    char text[4096];
    ssize_t got = read(fd, text, sizeof text - 1);
    close(fd);
    if (got <= 0) return;
    text[got] = '\0';
    const char *at = text;
    uint32_t found = 0;
    while (at) {
        if (strncmp(at, "theme=", 6) == 0) { found = (uint32_t)atoi(at + 6); break; }
        at = strchr(at, '\n');
        if (at) at++;
    }
    theme = found < 5 ? found : 0;
}

uint32_t blood_bn_tint(uint32_t rgb) {
    if (!theme_looked) blood_bn_theme_look();
    for (size_t i = 0; i < sizeof shades / sizeof *shades; i++)
        if (shades[i][0] == rgb) return shades[i][theme + 1];
    return rgb;
}
