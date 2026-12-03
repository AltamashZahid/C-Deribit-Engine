#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace de::rec {

// CRC-32 (IEEE 802.3, reflected polynomial 0xEDB88320): the checksum used by zlib, PNG
// and Ethernet. Table-driven, one byte per step. It runs on the recorder thread and in
// the reader, never on the market-data path.
namespace detail {
constexpr std::array<std::uint32_t, 256> make_crc_table() {
    std::array<std::uint32_t, 256> t{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
        t[i] = c;
    }
    return t;
}
inline constexpr auto kCrcTable = make_crc_table();
}  // namespace detail

// Continues a running CRC: crc32(b, nb, crc32(a, na)) == crc32(a+b, na+nb).
inline std::uint32_t crc32(const void* data, std::size_t len, std::uint32_t crc = 0) noexcept {
    const auto* p = static_cast<const unsigned char*>(data);
    crc = ~crc;
    for (std::size_t i = 0; i < len; ++i) crc = detail::kCrcTable[(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
    return ~crc;
}

}  // namespace de::rec
