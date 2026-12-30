# Cross-compiling mkviq

These instructions build Linux and Windows binaries on macOS. A cross-compiled binary must be run on its target OS and architecture.

## Raspberry Pi / Linux ARM

The repository includes a Zig-based cross-compilation setup. It provides the aarch64 libc headers and linker without requiring Linux cross-GCC or Docker. The `ring` crate's C and assembly code is compiled through `zig cc`.

Install Zig and the Rust target, then build:

```sh
brew install zig
rustup target add aarch64-unknown-linux-gnu
./cross/build-linux.sh
```

The output is:

```text
target/aarch64-unknown-linux-gnu/release/mkviq
```

For 32-bit Raspberry Pi OS, install the alternate Rust target and pass it to the script:

```sh
rustup target add armv7-unknown-linux-gnueabihf
./cross/build-linux.sh armv7-unknown-linux-gnueabihf
```

The script sets `CC_<target>`, `AR_<target>`, and Cargo's linker to the `cross/zig-cc` wrapper. The wrapper removes Rust's target-triple argument and the `-Wl,--fix-cortex-a53-843419` linker option, which Zig's linker does not accept. The Linux build targets glibc 2.28, so it runs on Raspberry Pi OS Bullseye (glibc 2.31), Bookworm (2.36), and newer. The aarch64 output is a roughly 3 MB stripped, dynamically linked ELF that uses `/lib/ld-linux-aarch64.so.1`.

Copy the executable to the Pi and run it there. The relay generates `mkviq.cert` and `mkviq.key` on first start; clients need the relay's `mkviq.cert`.

```sh
scp target/aarch64-unknown-linux-gnu/release/mkviq pi@raspberrypi:
```

The Mac cannot run the Linux binary directly, and the repository does not configure QEMU for Pi-target tests. Run functional checks on the Pi; native `cargo test` on the Mac still covers platform-independent logic.

### Pi Zero 2 W notes

Use 64-bit Raspberry Pi OS Lite for the aarch64 build. The relay is light (about 1–2 ms forwarding time in the measured loopback benchmark and well under one core at 720p), but 2.4 GHz Wi-Fi commonly limits real throughput to around 20–35 Mbps. Software x264 encoding on the four Cortex-A53 cores is around real-time at 720p30, so prefer copying already encoded video with `-c:v copy`, using hardware encoding, or publishing at 480p.

## Windows x86-64

Install MinGW-w64 and the Rust GNU target, then build:

```sh
brew install mingw-w64
rustup target add x86_64-pc-windows-gnu
./cross/build-windows.sh
```

The output is:

```text
target/x86_64-pc-windows-gnu/release/mkviq.exe
```

The Windows binary has the same CLI. Spool file I/O uses `seek_read`/`seek_write`. Differences from Unix:

- Signal-based jump-to-live is unavailable, including for `view --spool-mb`.
- Unix owner-only file permissions are unavailable for `mkviq.key` and spool files.
- Windows Defender Firewall may ask for UDP access when starting `serve`.
- The binary is built on the Mac and should be smoke-tested on a Windows machine.

Local `view ... | mpv -` and `web-view` work on Windows. The browser player uses localhost, which is a secure context for WebCodecs. A Windows client can also connect to a relay on a Mac using its LAN or Tailscale IP. The current Windows build has been verified to play video with E-AC-3 audio using `mkviq.exe view ... | mpv -`.
