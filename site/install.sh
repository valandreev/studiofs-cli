#!/bin/sh
# StudioFS installer for macOS and Linux.
#
#   curl -fsSL https://studiofs.app/install.sh | sh
#
# Installs the latest stable StudioFS release into ~/.local/bin, adds that folder
# to PATH and lists missing system components. If StudioFS is already installed,
# it does not replace it, only finishes a missing PATH entry, and points to `studiofs upgrade`.
#
# Everything runs inside main(), so a partially downloaded script does nothing.

set -eu

main() {
    releases="${STUDIOFS_INSTALL_RELEASES:-https://github.com/valandreev/studiofs-cli/releases}"
    bin_dir="$HOME/.local/bin"
    missing=""

    # 1. Already installed: never replace it here.
    existing=""
    if [ -e "$bin_dir/studiofs" ]; then
        existing="$bin_dir/studiofs"
    elif command -v studiofs >/dev/null 2>&1; then
        existing="$(command -v studiofs)"
    fi
    if [ -n "$existing" ]; then
        current="$("$existing" --version 2>/dev/null || true)"
        # Finish an earlier install that stopped before PATH was updated.
        if [ "$existing" = "$bin_dir/studiofs" ]; then add_to_path; fi
        say "StudioFS is already installed: $existing${current:+ ($current)}"
        say "To update it, run: studiofs upgrade"
        return 0
    fi

    need curl
    need tar

    # 2. Which package fits this computer.
    os="$(uname -s)"
    case "$os" in
        Darwin)
            # Under Rosetta uname -m reports x86_64, so ask the hardware.
            if [ "$(sysctl -n hw.optional.arm64 2>/dev/null || echo 0)" != 1 ]; then
                fail "StudioFS for macOS requires a Mac with Apple silicon. Intel Macs are not supported."
            fi
            target="aarch64-apple-darwin"
            check_macfuse
            ;;
        Linux)
            case "$(uname -m)" in
                x86_64 | amd64) arch="x86_64" ;;
                aarch64 | arm64) arch="aarch64" ;;
                *) fail "Unsupported processor: $(uname -m). StudioFS supports x86_64 and ARM64." ;;
            esac
            # Package minimums from tools/release/linux-packages.json.
            libs="$(ldconfig -p 2>/dev/null || /sbin/ldconfig -p 2>/dev/null || true)"
            if has_lib "$libs" libfuse3.so.4; then
                suffix="-fuse4" fuse_min="3.18.2" glibc_min="2.43"
            elif has_lib "$libs" libfuse3.so.3; then
                suffix="" fuse_min="3.10.2" glibc_min="2.34"
            else
                say "FUSE 3 is not installed, so the matching StudioFS package cannot be chosen."
                say "Install it first, then run this installer again:"
                say "  $(linux_install_hint)"
                fail "FUSE 3 (fuse3) is required."
            fi
            glibc="$(getconf GNU_LIBC_VERSION 2>/dev/null || true)"
            case "$glibc" in
                "glibc "*) ;;
                *) fail "StudioFS requires GNU/Linux with glibc." ;;
            esac
            if ! version_at_least "${glibc#glibc }" "$glibc_min"; then
                fail "StudioFS requires glibc $glibc_min or later (found ${glibc#glibc }). Use a newer distribution."
            fi
            fuse="$(fusermount3 --version 2>&1 | sed -n 's/.*version: *\([0-9][0-9.]*\).*/\1/p' || true)"
            if [ -z "$fuse" ] || [ "${fuse%%.*}" != "${fuse_min%%.*}" ] ||
                ! version_at_least "$fuse" "$fuse_min"; then
                add_missing "FUSE $fuse_min or a later ${fuse_min%%.*}.x release${fuse:+ (found $fuse)}: $(linux_install_hint)"
            fi
            # The updater runs this exact path, so another copy on PATH does not help.
            if [ ! -x /usr/bin/readelf ]; then
                add_missing "binutils, used by 'studiofs upgrade': $(linux_install_hint binutils)"
            fi
            target="$arch-linux-gnu$suffix"
            ;;
        *)
            fail "Unsupported system: $os. Use install.ps1 on Windows."
            ;;
    esac

    # 3. Latest stable release: GitHub redirects /latest to /tag/vX.Y.Z.
    tag_url="$(curl -fsSL -o /dev/null -w '%{url_effective}' "$releases/latest")" ||
        fail "Cannot reach GitHub Releases. Check the network connection and try again."
    tag="${tag_url##*/}"
    if ! printf '%s\n' "$tag" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$'; then
        fail "Cannot find the latest stable StudioFS release (got '$tag')."
    fi
    version="${tag#v}"
    name="studiofs-$version-$target"
    say "Installing StudioFS $version ($target)..."

    # 4. Download, verify and put the program in place.
    tmp="$(mktemp -d)"
    staged="$bin_dir/.studiofs.$$"
    trap 'rm -rf "$tmp" "$staged"' EXIT
    trap 'exit 1' HUP INT TERM
    download "$releases/download/$tag/$name.tar.gz" "$tmp/$name.tar.gz"
    download "$releases/download/$tag/$name.tar.gz.sha256" "$tmp/$name.tar.gz.sha256"
    expected="$(cat "$tmp/$name.tar.gz.sha256")"
    actual="$(sha256 "$tmp/$name.tar.gz")"
    if [ "$expected" != "$actual  $name.tar.gz" ]; then
        fail "Downloaded package failed the checksum test. Try again later."
    fi
    tar -xzf "$tmp/$name.tar.gz" -C "$tmp" "$name/studiofs" ||
        fail "The downloaded package is damaged."
    if [ -L "$tmp/$name/studiofs" ] || [ ! -f "$tmp/$name/studiofs" ]; then
        fail "The downloaded package is damaged."
    fi
    mkdir -p "$bin_dir"
    cp "$tmp/$name/studiofs" "$staged"
    chmod 755 "$staged"
    # A hard link never replaces an existing file, so a concurrent install keeps its copy.
    if ! ln "$staged" "$bin_dir/studiofs" 2>/dev/null; then
        if [ -e "$bin_dir/studiofs" ]; then
            add_to_path # The winning run may have stopped before PATH.
            say "StudioFS is already installed: $bin_dir/studiofs (installed by another run)"
            say "To update it, run: studiofs upgrade"
            return 0
        fi
        fail "Cannot install into $bin_dir: the folder must be writable and support hard links."
    fi
    rm -f "$staged"
    say "Installed $bin_dir/studiofs"

    # 5. PATH for new terminals.
    add_to_path

    # 6. What is still needed before mounting.
    if [ -n "$missing" ]; then
        say ""
        say "Missing components. Install them before using StudioFS:"
        printf '%s' "$missing"
    fi
    if started="$("$bin_dir/studiofs" --version 2>/dev/null)"; then
        say ""
        say "$started is ready. Open a new terminal and run: studiofs --help"
    else
        say ""
        say "StudioFS cannot start yet. Install the missing components above, then run: studiofs --help"
    fi
}

say() { printf '%s\n' "$*"; }

fail() {
    printf 'StudioFS installer: %s\n' "$*" >&2
    exit 1
}

need() {
    command -v "$1" >/dev/null 2>&1 || fail "'$1' is required. Install it and run the installer again."
}

add_missing() { missing="$missing  - $1
"; }

has_lib() { printf '%s\n' "$1" | grep -Eq "^[[:space:]]*$2[[:space:]]"; }

# version_at_least FOUND MINIMUM: compare up to three dotted numbers.
version_at_least() {
    awk -v a="$1" -v b="$2" 'BEGIN {
        split(a, x, "."); split(b, y, ".")
        for (i = 1; i <= 3; i++) {
            if (x[i] + 0 > y[i] + 0) exit 0
            if (x[i] + 0 < y[i] + 0) exit 1
        }
        exit 0
    }'
}

linux_install_hint() {
    packages="${1:-fuse3}"
    family=""
    if [ -r /etc/os-release ]; then
        # shellcheck disable=SC1091 # Read at run time on the user's system.
        family="$(. /etc/os-release; printf '%s %s' "${ID:-}" "${ID_LIKE:-}")"
    fi
    case " $family " in
        *" debian "* | *" ubuntu "*) printf 'sudo apt install %s' "$packages" ;;
        *" rhel "* | *" fedora "* | *" centos "* | *" rocky "*)
            [ "$packages" = fuse3 ] && packages="fuse3 fuse3-libs"
            printf 'sudo dnf install %s' "$packages"
            ;;
        *) printf 'install the %s package with your package manager' "$packages" ;;
    esac
}

check_macfuse() {
    plist="/Library/Filesystems/macfuse.fs/Contents/Info"
    found="$(defaults read "$plist" CFBundleShortVersionString 2>/dev/null || true)"
    # The same minimum as `studiofs doctor` (tools/release/platform-requirements.json).
    macfuse_min="5.5"
    if [ -z "$found" ] || [ "${found%%.*}" != "${macfuse_min%%.*}" ] ||
        ! version_at_least "$found" "$macfuse_min"; then
        add_missing "macFUSE $macfuse_min or a later ${macfuse_min%%.*}.x release${found:+ (found $found)} from https://macfuse.github.io/ or 'brew install --cask macfuse'. Then approve its system extension in System Settings > Privacy & Security and restart."
    fi
}

download() {
    curl -fsSL --retry 3 -o "$2" "$1" || fail "Download failed: $1"
}

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    else
        shasum -a 256 "$1" | cut -d ' ' -f 1
    fi
}

add_to_path() {
    case ":${PATH:-}:" in
        *":$bin_dir:"*) return 0 ;;
    esac
    # shellcheck disable=SC2016 # The profile must keep $HOME and $PATH unexpanded.
    line='export PATH="$HOME/.local/bin:$PATH"'
    case "${SHELL:-}" in
        */zsh) profile="$HOME/.zshrc" ;;
        */bash)
            if [ "$(uname -s)" = Darwin ]; then profile="$HOME/.bash_profile"; else profile="$HOME/.bashrc"; fi
            ;;
        */fish)
            profile="$HOME/.config/fish/conf.d/studiofs.fish"
            # shellcheck disable=SC2016
            line='fish_add_path -g "$HOME/.local/bin"'
            mkdir -p "$(dirname "$profile")"
            ;;
        *) profile="$HOME/.profile" ;;
    esac
    if ! grep -Fqs "$line" "$profile"; then
        printf '\n# Added by the StudioFS installer\n%s\n' "$line" >>"$profile"
        say "Added $bin_dir to PATH in $profile"
    fi
    say "Open a new terminal, or run now: export PATH=\"$bin_dir:\$PATH\""
}

main "$@"
