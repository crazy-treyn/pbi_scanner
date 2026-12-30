#pragma once

#include "duckdb/common/types.hpp"

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace duckdb {

std::string DecompressXpressLz77Framed(const std::string &compressed);

class XpressLz77FrameStream {
public:
  bool
  Feed(const_data_ptr_t data, idx_t size,
       const std::function<bool(const_data_ptr_t, idx_t)> &on_decompressed);
  void Finish() const;
  idx_t BufferedBytes() const;
  idx_t DecompressedBytes() const;

private:
  static constexpr idx_t FRAME_HEADER_SIZE = 8;
  static constexpr idx_t MAX_BLOCK_SIZE = 65535;
  static constexpr idx_t OUTPUT_PAD_SIZE = 64;

  void CompactIfNeeded();

  std::vector<uint8_t> buffer;
  idx_t read_offset = 0;
  idx_t decompressed_bytes = 0;
  bool seen_end_sentinel = false;
  std::vector<uint8_t> frame_out;
};

} // namespace duckdb
