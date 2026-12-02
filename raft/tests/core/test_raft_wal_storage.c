#include <turboraft/raft_wal_storage.h>
#include <turboraft/raft_snapshot_stream.h>

#include "raft_wal_storage_internal.h"

#include <tinytest.h>
#include <core/error.h>
#include <file/fs.h>
#include <xxhash.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    WAL_TEST_MAX_ENTRIES = 128U,
    WAL_TEST_MAX_SEGMENTS = 4U
};

static tr_raft_wal_storage_config_t wal_test_config(const char *prefix,
                                                    bool create)
{
    tr_raft_wal_storage_config_t config;
    memset(&config, 0, sizeof(config));
    config.path_prefix = prefix;
    config.segment_bytes = TR_RAFT_WAL_MIN_SEGMENT_BYTES;
    config.max_transaction_bytes = 8U * 1024U;
    config.max_live_segments = WAL_TEST_MAX_SEGMENTS;
    config.max_log_entries = WAL_TEST_MAX_ENTRIES;
    config.max_snapshot_bytes = 1024U;
    config.create_if_missing = create;
    return config;
}

static tr_raft_entry_t wal_test_entry(tr_raft_index_t index,
                                      tr_raft_term_t term,
                                      uint64_t command_id,
                                      const char *data)
{
    tr_raft_entry_t entry;
    size_t size = strlen(data) + 1U;
    memset(&entry, 0, sizeof(entry));
    entry.index = index;
    entry.term = term;
    entry.command_id = command_id;
    entry.data_length = size;
    memcpy(entry.data, data, size);
    return entry;
}

static void wal_test_path(char *output, size_t output_size,
                          const char *prefix, const char *suffix)
{
    snprintf(output, output_size, "%s%s", prefix, suffix);
}

static void wal_test_put_u64(uint8_t *output, uint64_t value)
{
    size_t index;

    for (index = 0U; index < 8U; ++index) {
        output[index] = (uint8_t)(value >> (index * 8U));
    }
}

typedef struct wal_generated_snapshot {
    uint64_t size;
    size_t read_calls;
    size_t max_requested;
} wal_generated_snapshot_t;

static int wal_generated_snapshot_read(
    void *context,
    uint64_t offset,
    uint8_t *buffer,
    size_t capacity,
    size_t *out_size)
{
    wal_generated_snapshot_t *source =
        (wal_generated_snapshot_t *)context;
    size_t index;

    if (source == NULL || out_size == NULL ||
        offset > source->size ||
        capacity > source->size - offset ||
        (capacity != 0U && buffer == NULL)) {
        return SALTS_EINVAL;
    }
    ++source->read_calls;
    if (capacity > source->max_requested) {
        source->max_requested = capacity;
    }
    for (index = 0U; index < capacity; ++index) {
        buffer[index] = (uint8_t)((offset + index) & 0xffU);
    }
    *out_size = capacity;
    return SALTS_OK;
}

static int wal_read_recovered_snapshot(
    const tr_raft_wal_recovery_t *recovery,
    uint8_t *buffer,
    size_t capacity)
{
    size_t read_size = 0U;

    if (recovery == NULL || recovery->snapshot_source.read_at == NULL ||
        recovery->snapshot_source.size != capacity) {
        return SALTS_EINVAL;
    }
    return recovery->snapshot_source.read_at(
        recovery->snapshot_source.context, 0U, buffer, capacity, &read_size) ==
               SALTS_OK &&
           read_size == capacity
               ? SALTS_OK
               : SALTS_EIO;
}

static int wal_test_copy_file(const char *source,
                              const char *destination)
{
    fs_buf_t bytes = {0};
    int result;

    if (source == NULL || destination == NULL) {
        return SALTS_EINVAL;
    }
    result = fs_read_file(source, &bytes);
    if (result == SALTS_OK) {
        result = fs_write_file(destination, &bytes);
    }
    fs_buf_free(&bytes);
    return result;
}

spec("raft segmented WAL storage")
{
    static char *directory;
    static char prefix[SALTS_FS_MAX_PATH];

    before_each() {
        directory = tt_make_temp_dir("turboraft-wal");
        check_not_null(directory);
        check_equal(fs_path_join(prefix, sizeof(prefix), directory, "log"), SALTS_OK);
    }

    after_each() {
        check_equal(tt_remove_tree(directory), 0);
        free(directory);
        directory = NULL;
    }

    it("reopens a replacement FSM snapshot with its matching suffix")
    {
        const tr_raft_conf_t configuration = {
            TR_RAFT_CONF_FINAL, 7U, 1U,
            {{1U, TR_RAFT_CONF_OLD_VOTER | TR_RAFT_CONF_NEW_VOTER}}};
        const uint8_t snapshot[] = {0x10U, 0x20U, 0x30U};
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entries[3];
        char snapshot_path[SALTS_FS_MAX_PATH];

        entries[0] = wal_test_entry(1U, 1U, 1U, "one");
        entries[1] = wal_test_entry(2U, 2U, 2U, "two");
        entries[2] = wal_test_entry(3U, 2U, 3U, "three");
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.write_hard_state(adapter.context, 2U, 1U),
                     SALTS_OK);
        check_equal(adapter.append_log(adapter.context, entries, 3U),
                     SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 3U),
                     SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_store_snapshot(
                         storage, 1U, 1U, &configuration,
                         snapshot, 1U), SALTS_OK);
        check_equal(tr_raft_wal_storage_store_snapshot(
                         storage, 2U, 2U, &configuration,
                         snapshot, sizeof(snapshot)), SALTS_OK);
        wal_test_path(snapshot_path, sizeof(snapshot_path), prefix,
                      ".snapshot.1.1");
        check_not_equal(fs_access(snapshot_path, SALTS_FS_ACCESS_EXISTS),
                        SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.snapshot_index, 2U);
        check_equal(recovery.snapshot_term, 2U);
        check_equal(recovery.commit_index, 3U);
        check_equal(recovery.entry_count, 1U);
        check_equal(recovery.entries[0].index, 3U);
        {
            uint8_t recovered[sizeof(snapshot)];

            check_equal(wal_read_recovered_snapshot(
                            &recovery, recovered, sizeof(recovered)),
                        SALTS_OK);
            check_equal(recovered, snapshot, sizeof(snapshot));
        }
        check_equal(recovery.snapshot_configuration.transition_id, 7U);
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        snprintf(snapshot_path, sizeof(snapshot_path), "%s.snapshot.2.2",
                 prefix);
        {
            fs_buf_t image = {0};
            check_equal(fs_read_file(snapshot_path, &image), SALTS_OK);
            check(image.len >= sizeof(snapshot));
            image.base[image.len - 1U] ^= 1;
            check_equal(fs_write_file(snapshot_path, &image), SALTS_OK);
            fs_buf_free(&image);
            check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_EPROTO);
        }
        check_equal(tt_remove_file(snapshot_path), 0);
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_EPROTO);
    }

    it("installs a remote FSM snapshot as the new recovery baseline")
    {
        const tr_raft_conf_t configuration = {
            TR_RAFT_CONF_FINAL, 9U, 1U,
            {{1U, TR_RAFT_CONF_OLD_VOTER | TR_RAFT_CONF_NEW_VOTER}}};
        const uint8_t snapshot[] = {0x41U, 0x42U};
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_wal_recovery_t recovery;
        char snapshot_path[SALTS_FS_MAX_PATH];

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_install_snapshot(
                         storage, 7U, 9U, 6U, &configuration,
                         snapshot, sizeof(snapshot)), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.term, 7U);
        check_equal(recovery.voted_for, 0U);
        check_equal(recovery.snapshot_index, 9U);
        check_equal(recovery.snapshot_term, 6U);
        check_equal(recovery.commit_index, 9U);
        check_equal(recovery.entry_count, 0U);
        {
            uint8_t recovered[sizeof(snapshot)];

            check_equal(wal_read_recovered_snapshot(
                            &recovery, recovered, sizeof(recovered)),
                        SALTS_OK);
            check_equal(recovered, snapshot, sizeof(snapshot));
        }
        tr_raft_wal_recovery_destroy(&recovery);
        {
            tr_raft_storage_t adapter;
            tr_raft_entry_t entries[] = {
                wal_test_entry(10U, 7U, 10U, "ten"),
                wal_test_entry(11U, 7U, 11U, "eleven")};
            check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
            check_equal(adapter.begin(adapter.context), SALTS_OK);
            check_equal(adapter.append_log(adapter.context, entries, 2U), SALTS_OK);
            check_equal(adapter.commit(adapter.context), SALTS_OK);
        }
        check_equal(tr_raft_wal_storage_install_snapshot(
                        storage, 8U, 10U, 7U, &configuration,
                        snapshot, 1U), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.term, 8U);
        check_equal(recovery.snapshot_index, 10U);
        check_equal(recovery.commit_index, 10U);
        check_equal(recovery.entry_count, 1U);
        check_equal(recovery.entries[0].command_id, 11U);
        {
            uint8_t recovered;
            check_equal(wal_read_recovered_snapshot(&recovery, &recovered, 1U), SALTS_OK);
            check_equal(recovered, snapshot[0]);
        }
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        wal_test_path(snapshot_path, sizeof(snapshot_path), prefix, ".snapshot.9.6");
        check_not_equal(fs_access(snapshot_path, SALTS_FS_ACCESS_EXISTS), SALTS_OK);
    }

    it("stores and recovers a database-scale snapshot as a bounded source")
    {
        enum {
            SNAPSHOT_BYTES =
                3U * TR_RAFT_WIRE_MAX_SNAPSHOT_CHUNK_BYTES + 17U
        };
        static const uint8_t expected_digest[
            TR_RAFT_WIRE_SNAPSHOT_DIGEST_SIZE] = {
            0xe1U, 0x6cU, 0x31U, 0x64U, 0x9aU, 0x00U, 0xe2U, 0x5aU,
            0x9eU, 0x92U, 0xf7U, 0x1dU, 0xeeU, 0x82U, 0xd2U, 0x69U,
            0xa4U, 0x5cU, 0x24U, 0xa6U, 0x23U, 0x22U, 0x8dU, 0xa6U,
            0x93U, 0x08U, 0xa3U, 0x4cU, 0x1dU, 0x16U, 0x3bU, 0xb0U
        };
        const tr_raft_conf_t configuration = {
            TR_RAFT_CONF_FINAL, 11U, 1U,
            {{1U, TR_RAFT_CONF_OLD_VOTER | TR_RAFT_CONF_NEW_VOTER}}
        };
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entry = wal_test_entry(1U, 1U, 1U, "one");
        tr_raft_snapshot_source_t source;
        wal_generated_snapshot_t generated;
        uint8_t sample[1024];
        size_t read_size = 0U;
        char snapshot_path[SALTS_FS_MAX_PATH];

        config.max_snapshot_bytes = SNAPSHOT_BYTES;
        memset(&source, 0, sizeof(source));
        memset(&generated, 0, sizeof(generated));
        generated.size = SNAPSHOT_BYTES;
        source.context = &generated;
        source.size = SNAPSHOT_BYTES;
        memcpy(source.digest, expected_digest, sizeof(expected_digest));
        source.read_at = wal_generated_snapshot_read;

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.write_hard_state(adapter.context, 1U, 1U),
                    SALTS_OK);
        check_equal(adapter.append_log(adapter.context, &entry, 1U),
                    SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 1U),
                    SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);

        check_equal(tr_raft_wal_storage_store_snapshot_source(
                         storage, 1U, 1U, &configuration, &source),
                    SALTS_OK);
        check(generated.read_calls >= 4U);
        check(generated.max_requested <=
              TR_RAFT_WIRE_MAX_SNAPSHOT_CHUNK_BYTES);

        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.snapshot_source.size, SNAPSHOT_BYTES);
        check_equal(recovery.snapshot_source.digest, expected_digest,
                    sizeof(expected_digest));
        check_not_null(recovery.snapshot_source.read_at);
        check_equal(recovery.snapshot_source.read_at(
                         recovery.snapshot_source.context, 65536U,
                         sample, sizeof(sample), &read_size),
                    SALTS_OK);
        check_equal(read_size, sizeof(sample));
        check_equal(sample[0], (uint8_t)(65536U & 0xffU));
        check_equal(sample[1023U],
                    (uint8_t)((65536U + 1023U) & 0xffU));

        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        snprintf(snapshot_path, sizeof(snapshot_path), "%s.snapshot.1.1",
                 prefix);
        check_equal(tt_remove_file(snapshot_path), 0);
    }

    it("checkpoints a fully compacted log and removes older segments")
    {
        const tr_raft_conf_t configuration = {
            TR_RAFT_CONF_FINAL, 1U, 1U,
            {{1U, TR_RAFT_CONF_OLD_VOTER | TR_RAFT_CONF_NEW_VOTER}}};
        const uint8_t snapshot[] = {0x55U};
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_entry_t entry = wal_test_entry(1U, 1U, 1U, "one");
        tr_raft_wal_recovery_t recovery;
        char first_segment[SALTS_FS_MAX_PATH];
        char second_segment[SALTS_FS_MAX_PATH];
        char snapshot_path[SALTS_FS_MAX_PATH];

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.write_hard_state(adapter.context, 1U, 1U),
                     SALTS_OK);
        check_equal(adapter.append_log(adapter.context, &entry, 1U), SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 1U), SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_store_snapshot(
                         storage, 1U, 1U, &configuration,
                         snapshot, sizeof(snapshot)), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        snprintf(first_segment, sizeof(first_segment), "%s.00000001.wal",
                 prefix);
        snprintf(second_segment, sizeof(second_segment), "%s.00000002.wal",
                 prefix);
        check_not_equal(fs_access(first_segment, SALTS_FS_ACCESS_EXISTS),
                     SALTS_OK);
        check_equal(fs_access(second_segment, SALTS_FS_ACCESS_EXISTS),
                     SALTS_OK);
        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.snapshot_index, 1U);
        check_equal(recovery.commit_index, 1U);
        check_equal(recovery.entry_count, 0U);
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        snprintf(snapshot_path, sizeof(snapshot_path), "%s.snapshot.1.1",
                 prefix);
        check_equal(tt_remove_file(snapshot_path), 0);
    }

    it("recovers committed hard state log and commit index")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entries[3];

        entries[0] = wal_test_entry(1U, 1U, 11U, "one");
        entries[1] = wal_test_entry(2U, 2U, 12U, "two");
        entries[2] = wal_test_entry(3U, 2U, 13U, "three");
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.write_hard_state(adapter.context, 2U, 1U),
                     SALTS_OK);
        check_equal(adapter.append_log(adapter.context, entries, 3U),
                     SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 3U),
                     SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);

        config.create_if_missing = false;
        storage = NULL;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.term, 2U);
        check_equal(recovery.voted_for, 1U);
        check_equal(recovery.commit_index, 3U);
        check_equal(recovery.entry_count, 3U);
        check_equal((const char *)recovery.entries[2].data, "three");
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
    }

    it("discards rollback and a torn final frame")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entry = wal_test_entry(1U, 1U, 21U, "only");
        char path[SALTS_FS_MAX_PATH];
        file_t file;
        static const uint8_t torn[] = {0x54U, 0x52U, 0x57U};

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.append_log(adapter.context, &entry, 1U), SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.write_hard_state(adapter.context, 9U, 1U),
                     SALTS_OK);
        check_equal(adapter.rollback(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);

        wal_test_path(path, sizeof(path), prefix, ".00000001.wal");
        file = fs_open(path, SALTS_FS_O_WRONLY | SALTS_FS_O_APPEND, 0);
        check_not_equal(file, SALTS_INVALID_FILE);
        check_equal(fs_write(file, (const char *)torn, sizeof(torn)),
                     (int)sizeof(torn));
        check_equal(fs_close(file), SALTS_OK);

        config.create_if_missing = false;
        storage = NULL;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.term, 0U);
        check_equal(recovery.entry_count, 1U);
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
    }

    it("rejects checksum corruption instead of skipping data")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_entry_t entry = wal_test_entry(1U, 1U, 31U, "value");
        char path[SALTS_FS_MAX_PATH];
        file_t file;
        uint8_t byte = 0xffU;

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.append_log(adapter.context, &entry, 1U), SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);

        wal_test_path(path, sizeof(path), prefix, ".00000001.wal");
        file = fs_open(path, SALTS_FS_O_RDWR, 0);
        check_not_equal(file, SALTS_INVALID_FILE);
        check_equal(fs_pwrite(file, (const char *)&byte, 1U, 96), 1);
        check_equal(fs_fsync(file), SALTS_OK);
        check_equal(fs_close(file), SALTS_OK);
        storage = NULL;
        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &storage),
                     SALTS_EPROTO);
        check_null(storage);
    }

    it("persists truncate and replacement entries in one transaction")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entries[3];
        tr_raft_entry_t replacements[2];

        entries[0] = wal_test_entry(1U, 1U, 41U, "one");
        entries[1] = wal_test_entry(2U, 1U, 42U, "old-two");
        entries[2] = wal_test_entry(3U, 1U, 43U, "old-three");
        replacements[0] = wal_test_entry(2U, 2U, 44U, "new-two");
        replacements[1] = wal_test_entry(3U, 2U, 45U, "new-three");
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.append_log(adapter.context, entries, 3U),
                     SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 1U),
                     SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.truncate_log(adapter.context, 2U), SALTS_OK);
        check_equal(adapter.append_log(adapter.context, replacements, 2U),
                     SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 3U),
                     SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.entry_count, 3U);
        check_equal(recovery.entries[1].term, 2U);
        check_equal((const char *)recovery.entries[2].data, "new-three");
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
    }

    it("rotates bounded segments and recovers a continuous log")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        char second_segment[SALTS_FS_MAX_PATH];
        size_t transaction_index;

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        for (transaction_index = 0U; transaction_index < 16U;
             ++transaction_index) {
            tr_raft_entry_t entries[8];
            size_t entry_index;
            for (entry_index = 0U; entry_index < 8U; ++entry_index) {
                tr_raft_index_t index = transaction_index * 8U +
                                        entry_index + 1U;
                entries[entry_index] = wal_test_entry(index, 1U,
                                                       100U + index, "x");
                entries[entry_index].data_length = TR_RAFT_MAX_ENTRY_BYTES;
                memset(entries[entry_index].data, (int)index,
                       sizeof(entries[entry_index].data));
            }
            check_equal(adapter.begin(adapter.context), SALTS_OK);
            check_equal(adapter.append_log(adapter.context, entries, 8U),
                         SALTS_OK);
            check_equal(adapter.write_commit_index(
                             adapter.context,
                             (transaction_index + 1U) * 8U), SALTS_OK);
            check_equal(adapter.commit(adapter.context), SALTS_OK);
        }
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        wal_test_path(second_segment, sizeof(second_segment), prefix,
                      ".00000002.wal");
        check_equal(fs_access(second_segment,
                                     SALTS_FS_ACCESS_EXISTS), SALTS_OK);
        config.create_if_missing = false;
        storage = NULL;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.entry_count, WAL_TEST_MAX_ENTRIES);
        check_equal(recovery.commit_index, WAL_TEST_MAX_ENTRIES);
        check_equal(recovery.entries[WAL_TEST_MAX_ENTRIES - 1U].index,
                      WAL_TEST_MAX_ENTRIES);
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
    }

    it("treats max_live_segments as live retention instead of lifetime sequence")
    {
        const tr_raft_conf_t configuration = {
            TR_RAFT_CONF_FINAL, 1U, 1U,
            {{1U, TR_RAFT_CONF_OLD_VOTER | TR_RAFT_CONF_NEW_VOTER}}
        };
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        char path[SALTS_FS_MAX_PATH];
        size_t cycle;

        config.max_live_segments = 1U;
        config.max_log_entries = 8U;

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_rebase_segment_sequence_for_test(
                        storage, TR_RAFT_WAL_MAX_LIVE_SEGMENTS),
                    SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        storage = NULL;
        config.create_if_missing = false;

        for (cycle = 1U; cycle <= 6U; ++cycle) {
            tr_raft_entry_t entry =
                wal_test_entry((tr_raft_index_t)cycle, 1U,
                               700U + cycle, "x");
            uint8_t snapshot = (uint8_t)cycle;

            check_equal(tr_raft_wal_storage_open(&config, &storage),
                        SALTS_OK);
            check_equal(tr_raft_wal_storage_bind(storage, &adapter),
                        SALTS_OK);
            check_equal(adapter.begin(adapter.context), SALTS_OK);
            check_equal(adapter.write_hard_state(adapter.context, 1U, 1U),
                        SALTS_OK);
            check_equal(adapter.append_log(adapter.context, &entry, 1U),
                        SALTS_OK);
            check_equal(adapter.write_commit_index(
                            adapter.context, (tr_raft_index_t)cycle),
                        SALTS_OK);
            check_equal(adapter.commit(adapter.context), SALTS_OK);
            check_equal(tr_raft_wal_storage_store_snapshot(
                            storage, (tr_raft_index_t)cycle, 1U,
                            &configuration, &snapshot, sizeof(snapshot)),
                        SALTS_OK);
            check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
            storage = NULL;

            config.create_if_missing = false;
            check_equal(tr_raft_wal_storage_open(&config, &storage),
                        SALTS_OK);
            memset(&recovery, 0, sizeof(recovery));
            check_equal(tr_raft_wal_storage_load(storage, &recovery),
                        SALTS_OK);
            check_equal(recovery.snapshot_index, cycle);
            check_equal(recovery.snapshot_term, 1U);
            check_equal(recovery.commit_index, cycle);
            check_equal(recovery.entry_count, 0U);
            tr_raft_wal_recovery_destroy(&recovery);
            check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
            storage = NULL;
        }

        wal_test_path(path, sizeof(path), prefix, ".manifest");
        check_equal(fs_access(path, SALTS_FS_ACCESS_EXISTS), SALTS_OK);
        snprintf(path, sizeof(path), "%s.%08llu.wal", prefix,
                 (unsigned long long)
                     (TR_RAFT_WAL_MAX_LIVE_SEGMENTS + 6ULL));
        check_equal(fs_access(path, SALTS_FS_ACCESS_EXISTS), SALTS_OK);
        check_equal(tt_remove_file(path), 0);
        snprintf(path, sizeof(path), "%s.%08u.wal", prefix,
                 TR_RAFT_WAL_MAX_LIVE_SEGMENTS);
        check_not_equal(fs_access(path, SALTS_FS_ACCESS_EXISTS),
                        SALTS_OK);

        snprintf(path, sizeof(path), "%s.snapshot.%u.1", prefix, 6U);
        check_equal(tt_remove_file(path), 0);
    }

    it("restores high-sequence backup only with its manifest")
    {
        const uint64_t high_sequence =
            (uint64_t)TR_RAFT_WAL_MAX_LIVE_SEGMENTS + UINT64_C(100);
        const char *source_prefix = prefix;
        char backup_prefix[SALTS_FS_MAX_PATH];
        char missing_manifest_prefix[SALTS_FS_MAX_PATH];
        check_equal(fs_path_join(backup_prefix, sizeof(backup_prefix), directory, "backup"), SALTS_OK);
        check_equal(fs_path_join(missing_manifest_prefix, sizeof(missing_manifest_prefix),
                                 directory, "missing-manifest"), SALTS_OK);
        tr_raft_wal_storage_config_t config =
            wal_test_config(source_prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entry = wal_test_entry(1U, 1U, 901U, "backup");
        char source_segment[SALTS_FS_MAX_PATH];
        char source_manifest[SALTS_FS_MAX_PATH];
        char backup_segment[SALTS_FS_MAX_PATH];
        char backup_manifest[SALTS_FS_MAX_PATH];
        char missing_segment[SALTS_FS_MAX_PATH];

        config.max_live_segments = 1U;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_rebase_segment_sequence_for_test(
                        storage, high_sequence),
                    SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.write_hard_state(adapter.context, 1U, 1U),
                    SALTS_OK);
        check_equal(adapter.append_log(adapter.context, &entry, 1U),
                    SALTS_OK);
        check_equal(adapter.write_commit_index(adapter.context, 1U),
                    SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        storage = NULL;

        snprintf(source_segment, sizeof(source_segment), "%s.%08llu.wal",
                 source_prefix, (unsigned long long)high_sequence);
        wal_test_path(source_manifest, sizeof(source_manifest),
                      source_prefix, ".manifest");
        snprintf(backup_segment, sizeof(backup_segment), "%s.%08llu.wal",
                 backup_prefix, (unsigned long long)high_sequence);
        wal_test_path(backup_manifest, sizeof(backup_manifest),
                      backup_prefix, ".manifest");
        snprintf(missing_segment, sizeof(missing_segment), "%s.%08llu.wal",
                 missing_manifest_prefix,
                 (unsigned long long)high_sequence);

        check_equal(wal_test_copy_file(source_segment, backup_segment),
                    SALTS_OK);
        check_equal(wal_test_copy_file(source_manifest, backup_manifest),
                    SALTS_OK);
        check_equal(wal_test_copy_file(source_segment, missing_segment),
                    SALTS_OK);

        config = wal_test_config(backup_prefix, false);
        config.max_live_segments = 1U;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.term, 1U);
        check_equal(recovery.commit_index, 1U);
        check_equal(recovery.entry_count, 1U);
        check_equal(recovery.entries[0].command_id, 901U);
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        storage = NULL;

        config = wal_test_config(missing_manifest_prefix, false);
        config.max_live_segments = 1U;
        check_equal(tr_raft_wal_storage_open(&config, &storage),
                    SALTS_ENOENT);
        check(storage == NULL);

        check_equal(tt_remove_file(source_segment), 0);
        check_equal(tt_remove_file(backup_segment), 0);
        check_equal(tt_remove_file(missing_segment), 0);
    }

    it("rejects a checksum-valid manifest whose live range overflows")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        fs_buf_t manifest = {0};
        char manifest_path[SALTS_FS_MAX_PATH];
        uint64_t checksum;

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        storage = NULL;

        wal_test_path(manifest_path, sizeof(manifest_path),
                      prefix, ".manifest");
        check_equal(fs_read_file(manifest_path, &manifest), SALTS_OK);
        check_equal(manifest.len, 40U);

        wal_test_put_u64((uint8_t *)manifest.base + 16U, UINT64_C(1));
        wal_test_put_u64((uint8_t *)manifest.base + 24U, UINT64_MAX);
        checksum = XXH3_64bits(manifest.base, 32U);
        wal_test_put_u64((uint8_t *)manifest.base + 32U, checksum);
        check_equal(fs_write_file(manifest_path, &manifest), SALTS_OK);
        fs_buf_free(&manifest);

        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &storage),
                    SALTS_EPROTO);
        check_null(storage);

    }

    it("bootstraps a durable manifest for a legacy bounded WAL")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *storage = NULL;
        tr_raft_storage_t adapter;
        config.max_live_segments = WAL_TEST_MAX_SEGMENTS;
        tr_raft_wal_recovery_t recovery;
        tr_raft_entry_t entry = wal_test_entry(1U, 1U, 801U, "legacy");
        char manifest_path[SALTS_FS_MAX_PATH];

        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(tr_raft_wal_storage_bind(storage, &adapter), SALTS_OK);
        check_equal(adapter.begin(adapter.context), SALTS_OK);
        check_equal(adapter.append_log(adapter.context, &entry, 1U),
                    SALTS_OK);
        check_equal(adapter.commit(adapter.context), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
        storage = NULL;

        wal_test_path(manifest_path, sizeof(manifest_path),
                      prefix, ".manifest");
        check_equal(tt_remove_file(manifest_path), 0);

        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &storage), SALTS_OK);
        check_equal(fs_access(
                        manifest_path, SALTS_FS_ACCESS_EXISTS), SALTS_OK);
        memset(&recovery, 0, sizeof(recovery));
        check_equal(tr_raft_wal_storage_load(storage, &recovery), SALTS_OK);
        check_equal(recovery.entry_count, 1U);
        check_equal(recovery.entries[0].command_id, 801U);
        tr_raft_wal_recovery_destroy(&recovery);
        check_equal(tr_raft_wal_storage_close(storage), SALTS_OK);
    }

    it("holds an exclusive lock for the storage lifetime")
    {
        tr_raft_wal_storage_config_t config = wal_test_config(prefix, true);
        tr_raft_wal_storage_t *first = NULL;
        tr_raft_wal_storage_t *second = NULL;

        check_equal(tr_raft_wal_storage_open(&config, &first), SALTS_OK);
        check_equal(tr_raft_wal_storage_open(&config, &second), SALTS_EBUSY);
        check_null(second);
        check_equal(tr_raft_wal_storage_close(first), SALTS_OK);
        config.create_if_missing = false;
        check_equal(tr_raft_wal_storage_open(&config, &second), SALTS_OK);
        check_equal(tr_raft_wal_storage_close(second), SALTS_OK);
    }
}
