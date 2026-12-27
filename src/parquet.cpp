#include "bridge.h"
#include <arrow/io/memory.h>
#include <arrow/util/key_value_metadata.h>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <parquet/api/reader.h>
#include <parquet/api/writer.h>

namespace pq = parquet;
static constexpr uint64_t Point::*fields[] = {&Point::series, &Point::time, &Point::value,
                                              &Point::start};

static Buffer copy_bytes(const void *p, size_t n) {
    void *copy = std::malloc(n);
    if (!copy)
        return {};
    return {std::memcpy(copy, p, n), n};
}

extern "C" int gs_has_parquet() { return 1; }

extern "C" Buffer gs_parquet_write(const Point *rows, size_t n, const char *meta, size_t len) try {
    pq::schema::NodeVector cols;
    for (const auto name : {"series", "time", "value", "start"})
        cols.push_back(pq::schema::Int64(name, pq::Repetition::REQUIRED));
    auto schema = std::static_pointer_cast<pq::schema::GroupNode>(
        pq::schema::GroupNode::Make("metrics", pq::Repetition::REQUIRED, cols));
    auto props = pq::WriterProperties::Builder()
                     .compression(pq::Compression::ZSTD)
                     ->compression_level(3)
                     ->build();
    auto sink = arrow::io::BufferOutputStream::Create();
    if (!sink.ok())
        return {};
    auto writer = pq::ParquetFileWriter::Open(
        *sink, schema, props, arrow::key_value_metadata({"gs01"}, {std::string(meta, len)}));
    auto group = writer->AppendRowGroup();
    std::vector<int64_t> column(n);
    for (auto field : fields) {
        for (size_t i = 0; i < n; ++i)
            column[i] = std::bit_cast<int64_t>(rows[i].*field);
        static_cast<pq::Int64Writer *>(group->NextColumn())
            ->WriteBatch(n, nullptr, nullptr, column.data());
    }
    writer->Close();
    auto result = (*sink)->Finish();
    if (!result.ok())
        return {};
    return copy_bytes((*result)->data(), (*result)->size());
} catch (...) {
    return {};
}

extern "C" Buffer gs_parquet_read(const char *data, size_t len, Point *rows, size_t n) try {
    auto source = std::make_shared<arrow::io::BufferReader>(arrow::Buffer::Wrap(data, len));
    auto reader = pq::ParquetFileReader::Open(source);
    const auto md = reader->metadata();
    if (md->num_row_groups() != 1 || md->num_columns() != 4 || !md->key_value_metadata() ||
        md->num_rows() != int64_t(n))
        return {};
    auto meta = md->key_value_metadata()->Get("gs01");
    if (!meta.ok())
        return {};
    auto group = reader->RowGroup(0);
    std::vector<int64_t> values(n);
    for (int c = 0; c < 4; ++c) {
        auto column = std::dynamic_pointer_cast<pq::Int64Reader>(group->Column(c));
        if (!column)
            return {};
        // ReadBatch can stop at a page boundary within one row group.
        size_t offset = 0;
        while (offset < n) {
            int64_t count = 0;
            const auto read = column->ReadBatch(n - offset, nullptr, nullptr,
                                                values.data() + offset, &count);
            if (read <= 0 || read != count || read > int64_t(n - offset))
                return {};
            offset += static_cast<size_t>(read);
        }
        for (size_t i = 0; i < n; ++i)
            rows[i].*fields[c] = std::bit_cast<uint64_t>(values[i]);
    }
    return copy_bytes(meta->data(), meta->size());
} catch (...) {
    return {};
}
