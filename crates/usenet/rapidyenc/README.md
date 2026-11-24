# rapidyenc

The decoder and CRC32 parts of [rapidyenc](https://github.com/animetosho/rapidyenc) at
`d223ecc`, unmodified. The encoder, crcutil and the old-MSVC `stdint.h` are left out;
`build.rs` compiles each instruction-set group with its own flags.

## License

rapidyenc is Public Domain, or [CC0](https://creativecommons.org/publicdomain/zero/1.0/legalcode)
where that isn't recognised.

The folding CRC32 (`src/crc_folding*.cc`) comes from [zlib-ng](https://github.com/zlib-ng/zlib-ng)
under the [zlib license](https://github.com/zlib-ng/zlib-ng/blob/develop/LICENSE.md).
