#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}


/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

typedef enum { FLIGHT_ACTIVE, FLIGHT_OK, FLIGHT_FAILED, FLIGHT_ABORTED } flight_state_t;

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* ---------- Student work: synchronization and in-flight state ---------- */

typedef struct inflight {
    char key[KEY_BUF];
    flight_state_t state;
    size_t refs;
    pthread_cond_t done;
    struct inflight *next;
} inflight_t;

struct cache_sync {
    pthread_mutex_t lock;
    pthread_cond_t throttle;
    pthread_cond_t admission;
    size_t next_sequence;
    inflight_t *head;
    size_t active_fetches;
    int shutdown;
};

static inflight_t *inflight_find(cache_sync_t *sync, const char *key) {
    for (inflight_t *f = sync->head; f; f = f->next) {
        if (strcmp(f->key, key) == 0)
            return f;
    }
    return NULL;
}
static void flight_release(inflight_t *flight) {
    if (--flight->refs == 0) {
        pthread_cond_destroy(&flight->done);
        free(flight);
    }
}
static flight_state_t flight_state(cache_sync_t *sync, inflight_t *f) {
    f->refs++;
    while(f->state == FLIGHT_ACTIVE && !sync->shutdown) {
        pthread_cond_wait(&f->done, &sync->lock);
    }
    flight_state_t state = sync->shutdown ? FLIGHT_ABORTED : f->state;
    flight_release(f);
    return state;
}
static void flight_complete(cache_sync_t *sync, inflight_t *f, flight_state_t state) {
    inflight_t **link = &sync->head;
    while (*link && *link != f)
        link = &(*link)->next;
    if(*link) {
        *link = f->next;
    }
    f->state = state;
    pthread_cond_broadcast(&f->done);
    flight_release(f);
}

static void key_event(event_context_t *ev, const char *event, const char *key) {
    output_event(ev, "%s req=%zu client=%d key=%s", event, ev->req_seq, ev->client_id, key);
}
static void reject_size(cache_t *cache, request_t *req,size_t size, event_context_t *ev) {
    cache->rejects++;
    output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, size);
}
/* The dispatcher assigns consecutive sequence numbers, but its workers can
 * reach the cache in any order. Order only their first locked section.
 * Waiting for a flight or doing backing I/O lets the next request enter. */
static void enter_request(cache_sync_t *sync, size_t sequence) {
    pthread_mutex_lock(&sync->lock);
    while (!sync->shutdown && sequence != sync->next_sequence)
        pthread_cond_wait(&sync->admission, &sync->lock);
    if (!sync->shutdown) {
        sync->next_sequence++;
        pthread_cond_broadcast(&sync->admission);
    }
}

/* ---------- Student work: cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    memset(cache, 0, sizeof(*cache));
    cache->bucket_count = BUCKET_COUNT;
    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = max_fetches ? max_fetches : 1;
    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0) {
        return -1;
    }
    cache->hash_buckets = calloc(cache->bucket_count, sizeof(cache_entry_t *));
    if (!cache->hash_buckets) {
        goto fail;
    }
    cache->sync = calloc(1, sizeof(*cache->sync));
    if(!cache->sync) {
        goto fail;
    }
    if(pthread_mutex_init(&cache->sync->lock, NULL) != 0) {
        goto fail;
    }
    if(pthread_cond_init(&cache->sync->throttle, NULL) != 0) {
        pthread_mutex_destroy(&cache->sync->lock);
        goto fail;
    }
    if (pthread_cond_init(&cache->sync->admission, NULL) != 0) {
        pthread_cond_destroy(&cache->sync->throttle);
        pthread_mutex_destroy(&cache->sync->lock);
        goto fail;
    }
    return 0;
fail:
    free(cache->sync);
    free(cache->hash_buckets);
    pool_destroy(&cache->pool);
    cache->sync = NULL;
    cache->hash_buckets = NULL;
    return -1;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    /* Publish shutdown under the lock and wake every waiting path. */
     cache_sync_t *sync = cache->sync;
     pthread_mutex_lock(&sync->lock);
     sync->shutdown = 1;
     output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);
     pthread_cond_broadcast(&sync->admission);
     pthread_cond_broadcast(&sync->throttle);
     for (inflight_t *f = sync->head; f; f = f->next) {
        pthread_cond_broadcast(&f->done);
    }
    pthread_mutex_unlock(&sync->lock);
}

void cache_destroy(cache_t *cache) {
    /* The driver joins workers before releasing shared cache state. */
     cache_sync_t *sync = cache->sync;
     if(sync) {
        while(sync->head) {
            inflight_t *f = sync->head;
            sync->head = f->next;
            pthread_cond_destroy(&f->done);
            free(f);
        }
        pthread_cond_destroy(&sync->admission);
        pthread_cond_destroy(&sync->throttle);
        pthread_mutex_destroy(&sync->lock);
        free(sync);
     }
     free(cache->hash_buckets);
     pool_destroy(&cache->pool);
     memset(cache, 0, sizeof(*cache));
}


/* ---------- Student work: GET request handler ---------- */

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;
    enter_request(sync, req->sequence);
    if(sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        goto out;
    }
    cache_entry_t *entry = index_find(cache, req->key);
    if(entry) {
        entry->reference_bit = 1;
        cache->hits++;
        key_event(ev, "HIT", req->key);
        goto out;
    }
    inflight_t *flight = inflight_find(sync, req->key);
    if(flight) {
        key_event(ev, "COALESCED_WAIT", req->key);
        flight_state_t state = flight_state(sync, flight);
        if(state == FLIGHT_ABORTED) {
            key_event(ev, "ABORT", req->key);
        } else if (state == FLIGHT_OK) {
            entry = index_find(cache, req->key);
            if(entry != NULL) {
                entry->reference_bit = 1;
            }
            cache->coalesced_hits++;
            key_event(ev, "COALESCED_HIT", req->key);
        } else {
            key_event(ev, "COALESCED_FAIL", req->key);
        }
        goto out;
    }
    flight = calloc(1, sizeof(*flight));
    if(!flight) {
        key_event(ev, "ABORT", req->key);
        goto out;
    }
    if(pthread_cond_init(&flight->done, NULL) != 0) {
        free(flight);
        key_event(ev, "ABORT", req->key);
        goto out;
    }
    memcpy(flight->key, req->key, KEY_MAX);
    flight->key[KEY_MAX] = '\0';
    flight->state = FLIGHT_ACTIVE;
    flight->refs = 1;
    flight->next = sync->head;
    sync->head = flight;
    cache->misses++;
    key_event(ev, "MISS", req->key);

    while(sync->active_fetches >= cache->max_fetches && !sync->shutdown) {
        pthread_cond_wait(&sync->throttle, &sync->lock);
    }
    if(sync->shutdown) {
        key_event(ev, "ABORT", req->key);
        flight_complete(sync, flight, FLIGHT_ABORTED);
        goto out;
    }
    sync->active_fetches++;
    cache->fetches++;
    if(sync->active_fetches > cache->peak_fetches) {
        cache->peak_fetches = sync->active_fetches;
    }
    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu",
                ev->req_seq, ev->client_id, req->key,
                sync->active_fetches, cache->max_fetches);
    pthread_mutex_unlock(&sync->lock);
    size_t fetch_size = 0;
    int rc = backing_fetch(req->key, &fetch_size);
    pthread_mutex_lock(&sync->lock);
    sync->active_fetches--;
    pthread_cond_signal(&sync->throttle);

    flight_state_t outcome = FLIGHT_FAILED;
    if(sync->shutdown) {
        key_event(ev, "ABORT", req->key);
        outcome = FLIGHT_ABORTED;
    } else if(rc != 0) {
        cache->fetch_fails++;
        key_event(ev, "FETCH_FAIL", req->key);
    } else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu",
             ev->req_seq, ev->client_id, req->key, fetch_size);
        if(fetch_size == 0 || fetch_size > cache->pool.size - HEADER_SIZE) {
            reject_size(cache, req, fetch_size, ev);
        } else if(allocate_and_insert(cache, req, fetch_size, ev) == 0) {
            outcome = FLIGHT_OK;
        } else {
            reject_size(cache, req, fetch_size, ev);
        }
    }
    flight_complete(sync, flight, outcome);
out:
    pthread_mutex_unlock(&sync->lock);
}

/* ---------- Student work: PUT request handler ---------- */

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {

    cache_sync_t *sync = cache->sync;
    enter_request(sync, req->sequence);

    inflight_t *flight;
    while(!sync->shutdown && (flight = inflight_find(sync, req->key)) != NULL) {
        (void)flight_state(sync, flight);
    }
    if(sync->shutdown) {
        key_event(ev, "ABORT", req->key);
        goto out;
    }
    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, req->size);
    if(req->size == 0 || req->size > cache->pool.size - HEADER_SIZE) {
        reject_size(cache, req, req->size, ev);
        goto out;
    }
    cache_entry_t *entry = index_find(cache, req->key);
    if(entry) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu",
                     ev->req_seq, ev->client_id, req->key,
                     entry->requested_size, req->size);
        index_remove(cache, entry);
        policy_remove(cache, entry);
        cache->occupancy -= entry->requested_size;
        pool_free(&cache->pool, entry->payload, ev);
    }
    if(allocate_and_insert(cache, req, req->size, ev) != 0) {
        reject_size(cache, req, req->size, ev);
    }
out:
    pthread_mutex_unlock(&sync->lock);
}
