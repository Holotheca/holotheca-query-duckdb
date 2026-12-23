/* SPDX-License-Identifier: Apache-2.0 */
/*
 * holotheca-query-duckdb prototype bridge.
 *
 * Optional analysis executable: embeds DuckDB through its C API, registers a
 * streaming table function `read_holobundle(path, table)` backed by the same
 * read-only HoloQuery engine used by the native CLI, and exposes each table as
 * a view for ordinary SQL.  No bulk copy/import is performed.
 *
 * Side-effect restrictions: in-memory database, external file access, network
 * extensions and extension autoload/autoinstall are disabled, configuration is
 * locked after view creation, temp space (if requested) is confined to the
 * caller-provided directory, and user SQL is limited to one SELECT/WITH/EXPLAIN
 * statement without semicolons.
 */
#define DUCKDB_API_ALLOW_DEPRECATED 1
#include "duckdb.h"
#include "holo/query.h"
#include "holo/bundle.h"

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#ifdef _WIN32
#include <windows.h>
#endif

typedef struct HBind {
    char *path;
    char *table;
    size_t columns;
    int *classes; /* 0 null/other, 1 int, 2 real, 3 text, 4 blob */
    char **names;
} HBind;

typedef struct HState {
    HoloQueryCatalog *catalog;
    HoloQueryCursor *cursor;
    HBind *bind;
    size_t columns;      /* projected columns */
    size_t *projection;  /* original column indices */
    int finished;
    size_t row_base;
} HState;

#define HOLO_ROWID_PROJECTION ((size_t)-1)

typedef struct HBridgeBundle {
    const char *alias;
    const char *path;
} HBridgeBundle;

static const char *g_primary_bundle = NULL;
static HBridgeBundle *g_attached = NULL;
static size_t g_attached_count = 0;

typedef struct HTimeoutWatchdog {
#ifdef _WIN32
    duckdb_connection connection;
    DWORD timeout_ms;
    HANDLE stop_event;
    HANDLE thread;
    volatile LONG interrupted;
#endif
    int requested;
} HTimeoutWatchdog;

#ifdef _WIN32
static DWORD WINAPI timeout_watchdog_main(LPVOID arg) {
    HTimeoutWatchdog *w = (HTimeoutWatchdog *)arg;
    if (WaitForSingleObject(w->stop_event, w->timeout_ms) == WAIT_TIMEOUT) {
        InterlockedExchange(&w->interrupted, 1);
        duckdb_interrupt(w->connection);
    }
    return 0;
}
#endif

static int start_timeout_watchdog(HTimeoutWatchdog *w, duckdb_connection con,
                                  long long timeout_ms, char *err,
                                  size_t errlen) {
    memset(w, 0, sizeof(*w));
    w->requested = timeout_ms >= 0;
    if (!w->requested) return 0;
#ifdef _WIN32
    if ((unsigned long long)timeout_ms > 0xffffffffULL) {
        snprintf(err, errlen, "timeout-ms is too large");
        return -1;
    }
    w->connection = con;
    w->timeout_ms = (DWORD)timeout_ms;
    w->stop_event = CreateEventW(NULL, TRUE, FALSE, NULL);
    if (w->stop_event == NULL) {
        snprintf(err, errlen, "cannot create timeout watch event");
        return -1;
    }
    w->thread = CreateThread(NULL, 0, timeout_watchdog_main, w, 0, NULL);
    if (w->thread == NULL) {
        CloseHandle(w->stop_event);
        w->stop_event = NULL;
        snprintf(err, errlen, "cannot create timeout watchdog thread");
        return -1;
    }
    return 0;
#else
    snprintf(err, errlen, "--timeout-ms is supported only on Windows in this prototype");
    return -1;
#endif
}

static void stop_timeout_watchdog(HTimeoutWatchdog *w) {
#ifdef _WIN32
    if (!w->requested) return;
    if (w->stop_event != NULL) SetEvent(w->stop_event);
    if (w->thread != NULL) {
        WaitForSingleObject(w->thread, INFINITE);
        CloseHandle(w->thread);
        w->thread = NULL;
    }
    if (w->stop_event != NULL) {
        CloseHandle(w->stop_event);
        w->stop_event = NULL;
    }
#else
    (void)w;
#endif
}

static int timeout_watchdog_fired(const HTimeoutWatchdog *w) {
#ifdef _WIN32
    return w->requested && w->interrupted != 0;
#else
    (void)w;
    return 0;
#endif
}

#ifdef _WIN32
static duckdb_connection g_console_connection = NULL;
static volatile LONG g_console_interrupted = 0;

static BOOL WINAPI console_ctrl_handler(DWORD event_type) {
    if (event_type == CTRL_C_EVENT || event_type == CTRL_BREAK_EVENT) {
        duckdb_connection con = g_console_connection;
        if (con != NULL) {
            InterlockedExchange(&g_console_interrupted, 1);
            duckdb_interrupt(con);
            return TRUE;
        }
    }
    return FALSE;
}
#endif

static int bundle_selected(const char *path) {
    if (path == NULL) return 0;
    if (g_primary_bundle != NULL && strcmp(path, g_primary_bundle) == 0)
        return 1;
    for (size_t i = 0; i < g_attached_count; i++)
        if (strcmp(path, g_attached[i].path) == 0) return 1;
    return 0;
}

static void free_bind(void *p) {
    HBind *b = (HBind *)p;
    if (b == NULL) return;
    free(b->path);
    free(b->table);
    free(b->classes);
    if (b->names != NULL) {
        for (size_t i = 0; i < b->columns; i++) free(b->names[i]);
        free(b->names);
    }
    free(b);
}

static void free_state(void *p) {
    HState *s = (HState *)p;
    if (s == NULL) return;
    if (s->cursor != NULL) holo_query_close(s->cursor);
    if (s->catalog != NULL) holo_query_catalog_free(s->catalog);
    free(s->projection);
    free(s);
}

static char *dupstr(const char *s) {
    size_t n = strlen(s);
    char *p = (char *)malloc(n + 1);
    if (p != NULL) memcpy(p, s, n + 1);
    return p;
}

static int valid_utf8(const unsigned char *p, size_t n) {
    for (size_t i = 0; i < n;) {
        unsigned char c = p[i];
        if (c < 0x80) { i++; continue; }
        size_t len;
        unsigned int cp;
        if (c >= 0xc2 && c <= 0xdf) { len = 2; cp = c & 0x1f; }
        else if (c >= 0xe0 && c <= 0xef) { len = 3; cp = c & 0x0f; }
        else if (c >= 0xf0 && c <= 0xf4) { len = 4; cp = c & 0x07; }
        else return 0;
        if (i + len > n) return 0;
        for (size_t k = 1; k < len; k++) {
            if ((p[i + k] & 0xc0) != 0x80) return 0;
            cp = (cp << 6) | (p[i + k] & 0x3f);
        }
        if (len == 3 && (cp < 0x800 || (cp >= 0xd800 && cp <= 0xdfff))) return 0;
        if (len == 4 && (cp < 0x10000 || cp > 0x10ffff)) return 0;
        i += len;
    }
    return 1;
}

static void append_escaped(char **out, size_t *len, size_t *cap, const char *s) {
    size_t n = strlen(s);
    while (*len + n * 6 + 2 > *cap) {
        size_t next = *cap ? *cap * 2 : 256;
        char *grown = (char *)realloc(*out, next);
        if (grown == NULL) return;
        *out = grown; *cap = next;
    }
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c == '"' || c == '\\') {
            (*out)[(*len)++] = '\\'; (*out)[(*len)++] = (char)c;
        } else if (c == '\n') { (*out)[(*len)++] = '\\'; (*out)[(*len)++] = 'n'; }
        else if (c == '\r') { (*out)[(*len)++] = '\\'; (*out)[(*len)++] = 'r'; }
        else if (c == '\t') { (*out)[(*len)++] = '\\'; (*out)[(*len)++] = 't'; }
        else if (c < 0x20) {
            char esc[8];
            snprintf(esc, sizeof(esc), "\\u%04x", c);
            memcpy(*out + *len, esc, 6); *len += 6;
        } else (*out)[(*len)++] = (char)c;
    }
}

static void bind_callback(duckdb_bind_info info) {
    char err[512]; err[0] = '\0';
    if (duckdb_bind_get_parameter_count(info) != 2) {
        duckdb_bind_set_error(info, "read_holobundle expects (path, table)");
        return;
    }
    duckdb_value pv = duckdb_bind_get_parameter(info, 0);
    duckdb_value tv = duckdb_bind_get_parameter(info, 1);
    char *path = duckdb_get_varchar(pv);
    char *table = duckdb_get_varchar(tv);
    duckdb_destroy_value(&pv);
    duckdb_destroy_value(&tv);
    if (path == NULL || table == NULL) {
        if (path) duckdb_free(path);
        if (table) duckdb_free(table);
        duckdb_bind_set_error(info, "read_holobundle path/table must be text constants");
        return;
    }
    if (!bundle_selected(path)) {
        duckdb_free(path);
        duckdb_free(table);
        duckdb_bind_set_error(info,
            "Holobundle path was not explicitly selected on the command line");
        return;
    }
    HBind *b = (HBind *)calloc(1, sizeof(HBind));
    if (b == NULL) {
        duckdb_free(path); duckdb_free(table);
        duckdb_bind_set_error(info, "out of memory");
        return;
    }
    b->path = dupstr(path);
    b->table = dupstr(table);
    duckdb_free(path); duckdb_free(table);
    if (b->path == NULL || b->table == NULL) {
        free_bind(b);
        duckdb_bind_set_error(info, "out of memory");
        return;
    }
    HoloQueryCatalog *cat = holo_query_catalog_new();
    if (cat == NULL || holo_query_catalog_add_bundle(cat, NULL, b->path, err, sizeof(err)) != 0) {
        if (cat) holo_query_catalog_free(cat);
        free_bind(b);
        duckdb_bind_set_error(info, err[0] ? err : "cannot open Holobundle");
        return;
    }
    size_t found = (size_t)-1;
    size_t nt = holo_query_catalog_table_count(cat);
    for (size_t i = 0; i < nt; i++) {
        const char *name = holo_query_catalog_table_name(cat, i);
        if (name != NULL && strcasecmp(name, b->table) == 0) { found = i; break; }
    }
    if (found == (size_t)-1) {
        holo_query_catalog_free(cat);
        duckdb_bind_set_error(info, "no such table in Holobundle");
        free_bind(b);
        return;
    }
    b->columns = holo_query_table_column_count(cat, found);
    b->classes = (int *)calloc(b->columns ? b->columns : 1, sizeof(int));
    b->names = (char **)calloc(b->columns ? b->columns : 1, sizeof(char *));
    if (b->classes == NULL || b->names == NULL) {
        holo_query_catalog_free(cat);
        duckdb_bind_set_error(info, "out of memory");
        free_bind(b);
        return;
    }
    for (size_t c = 0; c < b->columns; c++) {
        const char *cname = holo_query_table_column_name(cat, found, c);
        b->names[c] = dupstr(cname ? cname : "column");
        int cls = holo_query_table_column_class(cat, found, c);
        if (cls < 1 || cls > 4) cls = 3;
        b->classes[c] = cls;
        duckdb_type dt = DUCKDB_TYPE_VARCHAR;
        if (cls == 1) dt = DUCKDB_TYPE_BIGINT;
        else if (cls == 2) dt = DUCKDB_TYPE_DOUBLE;
        else if (cls == 4) dt = DUCKDB_TYPE_BLOB;
        duckdb_logical_type lt = duckdb_create_logical_type(dt);
        duckdb_bind_add_result_column(info, cname ? cname : "column", lt);
        duckdb_destroy_logical_type(&lt);
    }
    holo_query_catalog_free(cat);
    duckdb_bind_set_bind_data(info, b, free_bind);
}

static void init_callback(duckdb_init_info info) {
    HBind *b = (HBind *)duckdb_init_get_bind_data(info);
    HState *s = (HState *)calloc(1, sizeof(HState));
    if (s == NULL) {
        duckdb_init_set_error(info, "out of memory");
        return;
    }
    char err[512]; err[0] = '\0';
    s->catalog = holo_query_catalog_new();
    if (s->catalog == NULL || holo_query_catalog_add_bundle(s->catalog, NULL, b->path, err, sizeof(err)) != 0) {
        free_state(s);
        duckdb_init_set_error(info, err[0] ? err : "cannot open Holobundle");
        return;
    }
    idx_t req_proj = duckdb_init_get_column_count(info);
    idx_t nproj = req_proj;
    if (nproj > (idx_t)b->columns) nproj = (idx_t)b->columns;
    int zero_projection = nproj == 0;
    if (nproj == 0) nproj = 1; /* row count still needs a row-only SELECT */
    s->projection = (size_t *)calloc((size_t)nproj, sizeof(size_t));
    if (s->projection == NULL) {
        free_state(s);
        duckdb_init_set_error(info, "out of memory");
        return;
    }
    s->columns = (size_t)(zero_projection ? 0 : nproj);
    s->bind = b;
    size_t qn = strlen(b->table) * 2 + 64;
    for (idx_t j = 0; j < nproj; j++) {
        if (zero_projection) {
            s->projection[j] = HOLO_ROWID_PROJECTION;
        } else {
            idx_t oi = duckdb_init_get_column_index(info, j);
            if (oi == (idx_t)-1) {
                /* DuckDB uses the invalid column sentinel for its row-id
                 * projection (notably COUNT(*)); it is a BIGINT vector, not
                 * column zero of this table. */
                s->projection[j] = HOLO_ROWID_PROJECTION;
            } else if (oi < (idx_t)b->columns) {
                s->projection[j] = (size_t)oi;
            } else {
                free_state(s);
                duckdb_init_set_error(info, "projected column index is out of range");
                return;
            }
        }
        if (s->projection[j] == HOLO_ROWID_PROJECTION) qn += 4;
        else qn += strlen(b->names[s->projection[j]]) * 2 + 8;
    }
    char *sql = (char *)malloc(qn);
    if (sql == NULL) { free_state(s); duckdb_init_set_error(info, "out of memory"); return; }
    size_t at = (size_t)snprintf(sql, qn, "SELECT ");
    for (idx_t j = 0; j < nproj; j++) {
        if (j) at += (size_t)snprintf(sql + at, qn - at, ", ");
        if (s->projection[j] == HOLO_ROWID_PROJECTION) {
            sql[at++] = '1';
            continue;
        }
        sql[at++] = '"';
        for (const char *p = b->names[s->projection[j]]; *p; p++) {
            if (*p == '"') sql[at++] = '"';
            sql[at++] = *p;
        }
        sql[at++] = '"';
    }
    sql[at] = '\0';
    at += (size_t)snprintf(sql + at, qn - at, " FROM \"");
    for (const char *p = b->table; *p; p++) {
        if (*p == '"') sql[at++] = '"';
        sql[at++] = *p;
    }
    sql[at++] = '"'; sql[at] = '\0';
    s->cursor = holo_query_open(s->catalog, sql, err, sizeof(err));
    free(sql);
    if (s->cursor == NULL) {
        free_state(s);
        duckdb_init_set_error(info, err[0] ? err : "cannot open table scan");
        return;
    }
    /* Single-threaded streaming preserves package row order and bound memory. */
    duckdb_init_set_max_threads(info, 1);
    duckdb_init_set_init_data(info, s, free_state);
}

static void function_callback(duckdb_function_info info, duckdb_data_chunk output) {
    HState *s = (HState *)duckdb_function_get_init_data(info);
    if (s == NULL || s->finished) {
        duckdb_data_chunk_set_size(output, 0);
        return;
    }
    char err[512]; err[0] = '\0';
    HoloQueryBatch batch;
    int rc = holo_query_next_batch(s->cursor, &batch, 2048, err, sizeof(err));
    if (rc < 0) {
        s->finished = 1;
        duckdb_data_chunk_set_size(output, 0);
        duckdb_function_set_error(info, err[0] ? err : "query failed");
        return;
    }
    if (rc == 0) {
        s->finished = 1;
        duckdb_data_chunk_set_size(output, 0);
        return;
    }
    idx_t rows = (idx_t)batch.row_count;
    duckdb_data_chunk_set_size(output, rows);
    int failed = 0;
    for (size_t c = 0; c < s->columns && !failed; c++) {
        duckdb_vector vec = duckdb_data_chunk_get_vector(output, (idx_t)c);
        size_t orig = s->projection[c];
        if (orig == HOLO_ROWID_PROJECTION) {
            int64_t *data = (int64_t *)duckdb_vector_get_data(vec);
            for (idx_t r = 0; r < rows; r++)
                data[r] = (int64_t)(s->row_base + r);
            continue;
        }
        int cls = s->bind->classes[orig];
        if (cls == 1) {
            int64_t *data = (int64_t *)duckdb_vector_get_data(vec);
            for (idx_t r = 0; r < rows; r++) {
                HoloQueryValue *v = &batch.values[(size_t)r * s->columns + c];
                if (v->type == 0) {
                    duckdb_vector_ensure_validity_writable(vec);
                    uint64_t *valid = duckdb_vector_get_validity(vec);
                    duckdb_validity_set_row_invalid(valid, r);
                } else if (v->type == 1) data[r] = v->integer;
                else if (v->type == 2) data[r] = (int64_t)v->real;
                else { duckdb_function_set_error(info, "INTEGER column contains a non-numeric value"); failed = 1; break; }
            }
        } else if (cls == 2) {
            double *data = (double *)duckdb_vector_get_data(vec);
            for (idx_t r = 0; r < rows; r++) {
                HoloQueryValue *v = &batch.values[(size_t)r * s->columns + c];
                if (v->type == 0) {
                    duckdb_vector_ensure_validity_writable(vec);
                    uint64_t *valid = duckdb_vector_get_validity(vec);
                    duckdb_validity_set_row_invalid(valid, r);
                } else if (v->type == 2) data[r] = v->real;
                else if (v->type == 1) data[r] = (double)v->integer;
                else { duckdb_function_set_error(info, "REAL column contains a non-numeric value"); failed = 1; break; }
            }
        } else {
            for (idx_t r = 0; r < rows; r++) {
                HoloQueryValue *v = &batch.values[(size_t)r * s->columns + c];
                if (v->type == 0) {
                    duckdb_vector_ensure_validity_writable(vec);
                    uint64_t *valid = duckdb_vector_get_validity(vec);
                    duckdb_validity_set_row_invalid(valid, r);
                } else if ((cls == 3 && v->type == 3) || (cls == 4 && v->type == 4)) {
                    if (cls == 3 && !valid_utf8(v->bytes ? v->bytes : (const unsigned char *)"", v->len)) {
                        char msg[256];
                        snprintf(msg, sizeof(msg),
                                 "TEXT column '%s' contains bytes that are not valid UTF-8; DuckDB VARCHAR cannot represent them losslessly",
                                 s->bind->names[s->projection[c]]);
                        duckdb_function_set_error(info, msg);
                        failed = 1;
                        break;
                    }
                    duckdb_vector_assign_string_element_len(vec, r,
                                                            (const char *)(v->bytes ? v->bytes : (const unsigned char *)""),
                                                            (idx_t)v->len);
                } else {
                    duckdb_function_set_error(info, "TEXT/BLOB column contains a value of another storage class");
                    failed = 1; break;
                }
            }
        }
    }
    s->row_base += rows;
    holo_query_batch_free(&batch);
    if (failed) {
        s->finished = 1;
        duckdb_data_chunk_set_size(output, 0);
    }
}

static int read_only_sql(const char *sql) {
    const char *p = sql;
    while (*p && isspace((unsigned char)*p)) p++;
    static const char *const allowed[] = { "SELECT", "WITH", "EXPLAIN" };
    int ok = 0;
    for (size_t i = 0; i < 3; i++) {
        size_t n = strlen(allowed[i]);
        if (strncasecmp(p, allowed[i], n) == 0 &&
            (p[n] == '\0' || isspace((unsigned char)p[n]) || p[n] == '(')) {
            ok = 1; break;
        }
    }
    if (!ok) return 0;
    if (strchr(sql, ';') != NULL) {
        /* allow a single trailing semicolon */
        const char *semi = strchr(sql, ';');
        while (*semi == ';' || isspace((unsigned char)*semi)) semi++;
        if (*semi != '\0') return 0;
    }
    return 1;
}

static int sql_starts_explain(const char *sql) {
    while (*sql != '\0' && isspace((unsigned char)*sql)) sql++;
    if (strncasecmp(sql, "EXPLAIN", 7) != 0) return 0;
    unsigned char next = (unsigned char)sql[7];
    return next == '\0' || isspace(next) || next == '(';
}

static char *wrap_query_for_json(const char *sql) {
    size_t n = strlen(sql);
    while (n > 0 && (isspace((unsigned char)sql[n - 1]) || sql[n - 1] == ';'))
        n--;
    const char *prefix = "SELECT to_json(t) AS __holo_json_row FROM (";
    const char *suffix = ") AS t";
    size_t need = strlen(prefix) + n + strlen(suffix) + 1;
    char *wrapped = (char *)malloc(need);
    if (wrapped == NULL) return NULL;
    snprintf(wrapped, need, "%s%.*s%s", prefix, (int)n, sql, suffix);
    return wrapped;
}

/* Stream one to_json(row) VARCHAR per result row.  DuckDB's streaming result
 * API fetches data chunks directly, so the bridge does not need to materialize
 * the full result or hold all rows before writing the first JSON object. */
static int run_streaming_json(duckdb_connection con, const char *sql,
                              long long abort_after,
                              char *err, size_t errlen) {
    char *wrapped = wrap_query_for_json(sql);
    if (wrapped == NULL) {
        snprintf(err, errlen, "out of memory wrapping query");
        return -1;
    }
    duckdb_prepared_statement stmt = NULL;
    if (duckdb_prepare(con, wrapped, &stmt) != DuckDBSuccess) {
        const char *msg = stmt != NULL ? duckdb_prepare_error(stmt)
                                       : "cannot prepare statement";
        snprintf(err, errlen, "%s", msg != NULL ? msg : "prepare failed");
        if (stmt != NULL) duckdb_destroy_prepare(&stmt);
        free(wrapped);
        return -1;
    }
    free(wrapped);
    duckdb_pending_result pending = NULL;
    if (duckdb_pending_prepared_streaming(stmt, &pending) != DuckDBSuccess) {
        snprintf(err, errlen, "%s",
                 pending != NULL ? duckdb_pending_error(pending)
                                 : "cannot create pending streaming result");
        if (pending != NULL) duckdb_destroy_pending(&pending);
        duckdb_destroy_prepare(&stmt);
        return -1;
    }
    duckdb_pending_state state;
    do {
        state = duckdb_pending_execute_task(pending);
    } while (state == DUCKDB_PENDING_RESULT_NOT_READY);
    if (state == DUCKDB_PENDING_ERROR) {
        const char *msg = duckdb_pending_error(pending);
        snprintf(err, errlen, "%s", msg != NULL ? msg : "pending query error");
        duckdb_destroy_pending(&pending);
        duckdb_destroy_prepare(&stmt);
        return -1;
    }
    duckdb_result result;
    memset(&result, 0, sizeof(result));
    if (duckdb_execute_pending(pending, &result) != DuckDBSuccess) {
        const char *msg = duckdb_result_error(&result);
        if (msg == NULL || msg[0] == '\0') msg = duckdb_pending_error(pending);
        snprintf(err, errlen, "%s", msg != NULL ? msg : "query execution failed");
        duckdb_destroy_result(&result);
        duckdb_destroy_pending(&pending);
        duckdb_destroy_prepare(&stmt);
        return -1;
    }
    int first = 1;
    int failed = 0;
    int cancelled = 0;
    unsigned long long emitted = 0;
    if (fputc('[', stdout) == EOF) failed = 1;
    while (!failed) {
        if (abort_after >= 0 &&
            emitted >= (unsigned long long)abort_after) {
            cancelled = 1;
            break;
        }
        duckdb_data_chunk chunk = duckdb_stream_fetch_chunk(result);
        if (chunk == NULL) break;
        idx_t rows = duckdb_data_chunk_get_size(chunk);
        if (duckdb_data_chunk_get_column_count(chunk) != 1) {
            snprintf(err, errlen,
                     "internal bridge error: to_json wrapper returned multiple columns");
            failed = 1;
            duckdb_destroy_data_chunk(&chunk);
            break;
        }
        duckdb_vector vec = duckdb_data_chunk_get_vector(chunk, 0);
        duckdb_logical_type type = duckdb_vector_get_column_type(vec);
        duckdb_type dtype = duckdb_get_type_id(type);
        duckdb_destroy_logical_type(&type);
        if (dtype != DUCKDB_TYPE_VARCHAR) {
            snprintf(err, errlen,
                     "internal bridge error: to_json wrapper returned non-VARCHAR");
            failed = 1;
            duckdb_destroy_data_chunk(&chunk);
            break;
        }
        duckdb_string_t *values = (duckdb_string_t *)duckdb_vector_get_data(vec);
        uint64_t *validity = duckdb_vector_get_validity(vec);
        for (idx_t r = 0; r < rows; r++) {
            if (abort_after >= 0 &&
                emitted >= (unsigned long long)abort_after) {
                cancelled = 1;
                break;
            }
            const int valid = validity == NULL ||
                              ((validity[r / 64] >> (r % 64)) & 1ULL) != 0;
            const char *text = "null";
            uint32_t len = 4;
            if (valid) {
                len = duckdb_string_t_length(values[r]);
                text = duckdb_string_t_data(&values[r]);
            }
            if (!first && fputc(',', stdout) == EOF) {
                failed = 1;
                break;
            }
            if (len > 0 && fwrite(text, 1, len, stdout) != len) {
                failed = 1;
                break;
            }
            first = 0;
            emitted++;
        }
        duckdb_destroy_data_chunk(&chunk);
        if (cancelled) break;
        if (!failed && fflush(stdout) != 0) failed = 1;
    }
    const char *stream_error = duckdb_result_error(&result);
    int stream_error_seen = 0;
    if (!failed && !cancelled && stream_error != NULL &&
        stream_error[0] != '\0') {
        snprintf(err, errlen, "%s", stream_error);
        failed = 1;
        stream_error_seen = 1;
    }
    if (!failed || stream_error_seen) {
        if (fputs("]\n", stdout) < 0 || fflush(stdout) != 0) failed = 1;
    } else if (err[0] == '\0') {
        snprintf(err, errlen, "failed writing streamed JSON output");
    }
    if (cancelled && err[0] == '\0')
        snprintf(err, errlen, "cancelled by consumer after %llu row(s)",
                 emitted);
    duckdb_destroy_result(&result);
    duckdb_destroy_pending(&pending);
    duckdb_destroy_prepare(&stmt);
    return failed || cancelled ? -1 : 0;
}

static char *quote_identifier(const char *text) {
    size_t n = strlen(text);
    char *out = (char *)malloc(n * 2 + 3);
    if (out == NULL) return NULL;
    size_t at = 0;
    out[at++] = '"';
    for (size_t i = 0; i < n; i++) {
        if (text[i] == '"') out[at++] = '"';
        out[at++] = text[i];
    }
    out[at++] = '"';
    out[at] = '\0';
    return out;
}

static char *quote_string(const char *text) {
    size_t n = strlen(text);
    char *out = (char *)malloc(n * 2 + 3);
    if (out == NULL) return NULL;
    size_t at = 0;
    out[at++] = '\'';
    for (size_t i = 0; i < n; i++) {
        if (text[i] == '\'') out[at++] = '\'';
        out[at++] = text[i];
    }
    out[at++] = '\'';
    out[at] = '\0';
    return out;
}

static int create_bundle_views(duckdb_connection con, const char *bundle,
                               const char *schema, char *err, size_t errlen) {
    HoloQueryCatalog *cat = holo_query_catalog_new();
    char open_err[512];
    open_err[0] = '\0';
    if (cat == NULL ||
        holo_query_catalog_add_bundle(cat, NULL, bundle, open_err,
                                      sizeof(open_err)) != 0) {
        snprintf(err, errlen, "cannot open bundle %s: %s", bundle,
                 open_err[0] ? open_err : "out of memory");
        if (cat != NULL) holo_query_catalog_free(cat);
        return -1;
    }
    size_t nt = holo_query_catalog_table_count(cat);
    for (size_t i = 0; i < nt; i++) {
        const char *tname = holo_query_catalog_table_name(cat, i);
        if (tname == NULL) continue;
        char *lit_path = quote_string(bundle);
        char *lit_table = quote_string(tname);
        char *quoted_table = quote_identifier(tname);
        char *quoted_schema = schema != NULL ? quote_identifier(schema) : NULL;
        if (lit_path == NULL || lit_table == NULL || quoted_table == NULL ||
            (schema != NULL && quoted_schema == NULL)) {
            free(lit_path); free(lit_table); free(quoted_table);
            free(quoted_schema);
            holo_query_catalog_free(cat);
            snprintf(err, errlen, "out of memory creating bundle views");
            return -1;
        }
        size_t need = strlen(lit_path) + strlen(lit_table) +
                      strlen(quoted_table) +
                      (quoted_schema != NULL ? strlen(quoted_schema) + 2 : 0) +
                      96;
        char *ddl = (char *)malloc(need);
        if (ddl == NULL) {
            free(lit_path); free(lit_table); free(quoted_table);
            free(quoted_schema);
            holo_query_catalog_free(cat);
            snprintf(err, errlen, "out of memory creating bundle views");
            return -1;
        }
        if (schema != NULL) {
            snprintf(ddl, need,
                     "CREATE VIEW %s.%s AS SELECT * FROM read_holobundle(%s, %s)",
                     quoted_schema, quoted_table, lit_path, lit_table);
        } else {
            snprintf(ddl, need,
                     "CREATE VIEW %s AS SELECT * FROM read_holobundle(%s, %s)",
                     quoted_table, lit_path, lit_table);
        }
        duckdb_result cr;
        if (duckdb_query(con, ddl, &cr) != DuckDBSuccess) {
            snprintf(err, errlen, "view creation failed for %s: %s", tname,
                     duckdb_result_error(&cr));
            duckdb_destroy_result(&cr);
            free(ddl); free(lit_path); free(lit_table);
            free(quoted_table); free(quoted_schema);
            holo_query_catalog_free(cat);
            return -1;
        }
        duckdb_destroy_result(&cr);
        free(ddl); free(lit_path); free(lit_table);
        free(quoted_table); free(quoted_schema);
    }
    holo_query_catalog_free(cat);
    return 0;
}

static int create_schema(duckdb_connection con, const char *alias,
                         char *err, size_t errlen) {
    char *quoted = quote_identifier(alias);
    if (quoted == NULL) {
        snprintf(err, errlen, "out of memory creating schema");
        return -1;
    }
    size_t need = strlen(quoted) + 32;
    char *ddl = (char *)malloc(need);
    if (ddl == NULL) {
        free(quoted);
        snprintf(err, errlen, "out of memory creating schema");
        return -1;
    }
    snprintf(ddl, need, "CREATE SCHEMA %s", quoted);
    duckdb_result cr;
    if (duckdb_query(con, ddl, &cr) != DuckDBSuccess) {
        snprintf(err, errlen, "schema creation failed: %s",
                 duckdb_result_error(&cr));
        duckdb_destroy_result(&cr);
        free(ddl); free(quoted);
        return -1;
    }
    duckdb_destroy_result(&cr);
    free(ddl); free(quoted);
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: holotheca-duckdb <bundle.holobundle> \"SELECT ...\" [--attach alias=bundle]... [--memory-limit X] [--threads N] [--temp-dir DIR] [--abort-after N] [--timeout-ms N]\n");
        return 2;
    }
    const char *bundle = argv[1];
    const char *sql = argv[2];
    const char *mem = "512MB";
    const char *threads = "2";
    const char *tempdir = NULL;
    long long abort_after = -1;
    long long timeout_ms = -1;
    HBridgeBundle *attached = NULL;
    size_t attached_count = 0, attached_cap = 0;
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "--memory-limit") == 0 && i + 1 < argc) mem = argv[++i];
        else if (strcmp(argv[i], "--threads") == 0 && i + 1 < argc) threads = argv[++i];
        else if (strcmp(argv[i], "--temp-dir") == 0 && i + 1 < argc) tempdir = argv[++i];
        else if (strcmp(argv[i], "--abort-after") == 0 && i + 1 < argc) {
            const char *value = argv[++i];
            char *end = NULL;
            long long parsed = strtoll(value, &end, 10);
            if (end == value || *end != '\0' || parsed < 0) {
                fprintf(stderr, "duckdb bridge: --abort-after expects a non-negative integer\n");
                return 2;
            }
            abort_after = parsed;
        }
        else if (strcmp(argv[i], "--timeout-ms") == 0 && i + 1 < argc) {
            const char *value = argv[++i];
            char *end = NULL;
            long long parsed = strtoll(value, &end, 10);
            if (end == value || *end != '\0' || parsed < 0) {
                fprintf(stderr, "duckdb bridge: --timeout-ms expects a non-negative integer\n");
                return 2;
            }
            timeout_ms = parsed;
        }
        else if (strcmp(argv[i], "--attach") == 0 && i + 1 < argc) {
            const char *spec = argv[++i];
            const char *eq = strchr(spec, '=');
            if (eq == NULL || eq == spec || eq[1] == '\0') {
                fprintf(stderr, "duckdb bridge: --attach expects alias=bundle-path\n");
                return 2;
            }
            size_t alias_len = (size_t)(eq - spec);
            char *alias = (char *)malloc(alias_len + 1);
            if (alias == NULL) {
                fprintf(stderr, "duckdb bridge: out of memory\n");
                return 1;
            }
            memcpy(alias, spec, alias_len);
            alias[alias_len] = '\0';
            if (strcasecmp(alias, "main") == 0) {
                fprintf(stderr, "duckdb bridge: --attach alias 'main' is reserved for the primary bundle\n");
                free(alias);
                return 2;
            }
            int duplicate = 0;
            for (size_t a = 0; a < attached_count; a++)
                if (strcasecmp(attached[a].alias, alias) == 0) duplicate = 1;
            if (duplicate) {
                fprintf(stderr, "duckdb bridge: duplicate --attach alias: %s\n", alias);
                free(alias);
                return 2;
            }
            if (attached_count == attached_cap) {
                size_t next = attached_cap ? attached_cap * 2 : 4;
                HBridgeBundle *grown = (HBridgeBundle *)realloc(
                    attached, next * sizeof(HBridgeBundle));
                if (grown == NULL) {
                    fprintf(stderr, "duckdb bridge: out of memory\n");
                    free(alias);
                    return 1;
                }
                attached = grown;
                attached_cap = next;
            }
            attached[attached_count].alias = alias;
            attached[attached_count].path = eq + 1;
            attached_count++;
        }
        else { fprintf(stderr, "unknown argument: %s\n", argv[i]); return 2; }
    }
    g_primary_bundle = bundle;
    g_attached = attached;
    g_attached_count = attached_count;
    if (!read_only_sql(sql)) {
        fprintf(stderr, "duckdb bridge: only one read-only SELECT/WITH/EXPLAIN statement is allowed\n");
        return 2;
    }
    duckdb_config config;
    if (duckdb_create_config(&config) != DuckDBSuccess) {
        fprintf(stderr, "duckdb bridge: cannot create config\n");
        return 1;
    }
    const char *temp_option = tempdir;
    (void)temp_option;
    if (duckdb_set_config(config, "memory_limit", mem) != DuckDBSuccess ||
        duckdb_set_config(config, "threads", threads) != DuckDBSuccess) {
        fprintf(stderr, "duckdb bridge: invalid memory/thread option\n");
        duckdb_destroy_config(&config);
        return 1;
    }
    if (tempdir != NULL) {
        if (duckdb_set_config(config, "temp_directory", tempdir) != DuckDBSuccess) {
            fprintf(stderr, "duckdb bridge: invalid temp directory option\n");
            duckdb_destroy_config(&config);
            return 1;
        }
    }
    duckdb_set_config(config, "enable_external_access", "false");
    duckdb_set_config(config, "autoinstall_known_extensions", "false");
    duckdb_set_config(config, "autoload_known_extensions", "false");
    duckdb_set_config(config, "allow_unsigned_extensions", "false");
    duckdb_database db = NULL;
    duckdb_connection con = NULL;
    char *open_error = NULL;
    if (duckdb_open_ext(NULL, &db, config, &open_error) != DuckDBSuccess) {
        fprintf(stderr, "duckdb bridge: open failed: %s\n", open_error ? open_error : "unknown");
        if (open_error) duckdb_free(open_error);
        duckdb_destroy_config(&config);
        return 1;
    }
    duckdb_destroy_config(&config);
    if (duckdb_connect(db, &con) != DuckDBSuccess) {
        fprintf(stderr, "duckdb bridge: connect failed\n");
        duckdb_close(&db);
        return 1;
    }
    duckdb_table_function tf = duckdb_create_table_function();
    duckdb_table_function_set_name(tf, "read_holobundle");
    duckdb_logical_type ptype = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_table_function_add_parameter(tf, ptype);
    duckdb_table_function_add_parameter(tf, ptype);
    duckdb_destroy_logical_type(&ptype);
    duckdb_table_function_set_bind(tf, bind_callback);
    duckdb_table_function_set_init(tf, init_callback);
    duckdb_table_function_set_function(tf, function_callback);
    duckdb_table_function_supports_projection_pushdown(tf, true);
    if (duckdb_register_table_function(con, tf) != DuckDBSuccess) {
        fprintf(stderr, "duckdb bridge: cannot register read_holobundle table function\n");
        duckdb_destroy_table_function(&tf);
        duckdb_disconnect(&con); duckdb_close(&db);
        return 1;
    }
    duckdb_destroy_table_function(&tf);
    /* Primary views live in the default `main` schema; attached bundles each
     * get an explicit schema.  Only these CLI-selected paths may be opened by
     * the read_holobundle table function. */
    {
        char view_err[512];
        if (create_bundle_views(con, bundle, NULL, view_err, sizeof(view_err)) != 0) {
            fprintf(stderr, "duckdb bridge: %s\n", view_err);
            duckdb_disconnect(&con); duckdb_close(&db);
            return 1;
        }
        for (size_t a = 0; a < attached_count; a++) {
            if (create_schema(con, attached[a].alias, view_err, sizeof(view_err)) != 0 ||
                create_bundle_views(con, attached[a].path, attached[a].alias,
                                    view_err, sizeof(view_err)) != 0) {
                fprintf(stderr, "duckdb bridge: %s\n", view_err);
                duckdb_disconnect(&con); duckdb_close(&db);
                return 1;
            }
        }
    }
    /* Lock settings so the user query cannot loosen the sandbox. */
    {
        duckdb_result lockr;
        if (duckdb_query(con, "SET lock_configuration=true", &lockr) != DuckDBSuccess) {
            fprintf(stderr, "duckdb bridge: cannot lock configuration: %s\n", duckdb_result_error(&lockr));
            duckdb_destroy_result(&lockr);
            duckdb_disconnect(&con); duckdb_close(&db);
            return 1;
        }
        duckdb_destroy_result(&lockr);
    }
    HTimeoutWatchdog watchdog;
    char watchdog_err[256];
    watchdog_err[0] = '\0';
    if (start_timeout_watchdog(&watchdog, con, timeout_ms, watchdog_err,
                               sizeof(watchdog_err)) != 0) {
        fprintf(stderr, "duckdb bridge: %s\n", watchdog_err);
        duckdb_disconnect(&con);
        duckdb_close(&db);
        return timeout_ms >= 0 ? 2 : 1;
    }
#ifdef _WIN32
    g_console_interrupted = 0;
    g_console_connection = con;
    SetConsoleCtrlHandler(NULL, FALSE); /* re-enable CTRL+C for new process groups */
    SetConsoleCtrlHandler(console_ctrl_handler, TRUE);
#endif
    holo_bundle_io_stats_begin();
    if (!sql_starts_explain(sql)) {
        char stream_err[512];
        stream_err[0] = '\0';
        int rc = run_streaming_json(con, sql, abort_after, stream_err,
                                    sizeof(stream_err));
        holo_bundle_io_stats_end();
        int timed_out = timeout_watchdog_fired(&watchdog);
        int console_fired = 0;
#ifdef _WIN32
        g_console_connection = NULL;
        console_fired = InterlockedExchange(&g_console_interrupted, 0);
        SetConsoleCtrlHandler(console_ctrl_handler, FALSE);
#endif
        stop_timeout_watchdog(&watchdog);
        if (rc != 0 && timed_out)
            snprintf(stream_err, sizeof(stream_err),
                     "timeout after %lld ms; query interrupted", timeout_ms);
        else if (rc != 0 && console_fired)
            snprintf(stream_err, sizeof(stream_err),
                     "query interrupted by console signal");
        if (rc != 0)
            fprintf(stderr, "duckdb error: %s\n",
                    stream_err[0] ? stream_err : "streaming query failed");
        duckdb_disconnect(&con);
        duckdb_close(&db);
        return rc == 0 ? 0 : 1;
    }
    duckdb_result result;
    duckdb_state query_state = duckdb_query(con, sql, &result);
    holo_bundle_io_stats_end();
    int timed_out = timeout_watchdog_fired(&watchdog);
    int console_fired = 0;
#ifdef _WIN32
    g_console_connection = NULL;
    console_fired = InterlockedExchange(&g_console_interrupted, 0);
    SetConsoleCtrlHandler(console_ctrl_handler, FALSE);
#endif
    stop_timeout_watchdog(&watchdog);
    if (query_state != DuckDBSuccess) {
        if (timed_out)
            fprintf(stderr, "duckdb error: timeout after %lld ms; query interrupted\n",
                    timeout_ms);
        else if (console_fired)
            fprintf(stderr, "duckdb error: query interrupted by console signal\n");
        else
            fprintf(stderr, "duckdb error: %s\n", duckdb_result_error(&result));
        duckdb_destroy_result(&result);
        duckdb_disconnect(&con); duckdb_close(&db);
        return 1;
    }
    {
        idx_t rows = duckdb_row_count(&result);
        idx_t cols = duckdb_column_count(&result);
        char *out = (char *)malloc(256);
        size_t olen = 0, ocap = 256;
        if (out != NULL) {
            out[olen++] = '[';
            for (idx_t r = 0; r < rows; r++) {
                if (r) out[olen++] = ',';
                out[olen++] = '{';
                for (idx_t c = 0; c < cols; c++) {
                    if (c) out[olen++] = ',';
                    const char *name = duckdb_column_name(&result, c);
                    out[olen++] = '"';
                    append_escaped(&out, &olen, &ocap, name ? name : "");
                    out[olen++] = '"'; out[olen++] = ':';
                    duckdb_type dt = duckdb_column_type(&result, c);
                    if (duckdb_value_is_null(&result, c, r)) {
                        while (olen + 5 > ocap) { ocap *= 2; out = (char *)realloc(out, ocap); }
                        memcpy(out + olen, "null", 4); olen += 4;
                    } else {
                        char *s = duckdb_value_varchar(&result, c, r);
                        int numeric = dt == DUCKDB_TYPE_BIGINT || dt == DUCKDB_TYPE_INTEGER ||
                                      dt == DUCKDB_TYPE_DOUBLE || dt == DUCKDB_TYPE_FLOAT ||
                                      dt == DUCKDB_TYPE_BOOLEAN || dt == DUCKDB_TYPE_HUGEINT ||
                                      dt == DUCKDB_TYPE_UBIGINT || dt == DUCKDB_TYPE_UINTEGER ||
                                      dt == DUCKDB_TYPE_SMALLINT || dt == DUCKDB_TYPE_TINYINT;
                        if (!numeric) {
                            while (olen + 2 > ocap) { ocap *= 2; out = (char *)realloc(out, ocap); }
                            out[olen++] = '"';
                        }
                        append_escaped(&out, &olen, &ocap, s ? s : "");
                        if (!numeric) {
                            while (olen + 2 > ocap) { ocap *= 2; out = (char *)realloc(out, ocap); }
                            out[olen++] = '"';
                        }
                        if (s) duckdb_free(s);
                    }
                }
                while (olen + 4 > ocap) { ocap *= 2; out = (char *)realloc(out, ocap); }
                out[olen++] = '}';
            }
            while (olen + 4 > ocap) { ocap *= 2; out = (char *)realloc(out, ocap); }
            out[olen++] = ']'; out[olen++] = '\n';
            fwrite(out, 1, olen, stdout);
            free(out);
        }
    }
    duckdb_destroy_result(&result);
    duckdb_disconnect(&con);
    duckdb_close(&db);
    return 0;
}
