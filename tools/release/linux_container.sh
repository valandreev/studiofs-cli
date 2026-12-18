#!/bin/bash
# Run only inside the disposable build and runtime images in release.yml.
set -euo pipefail
source /etc/os-release
echo "$PRETTY_NAME $(uname -m)"
build=()
case "$ID" in
    rocky)
        repos=()
        if [[ "$VERSION_ID" == 9.4 ]]; then
            # Current mirrors would silently turn the baseline into current 9.x.
            vault=https://dl.rockylinux.org/vault/rocky/9.4
            repos=('--disablerepo=*'
                   "--repofrompath=base,$vault/BaseOS/\$basearch/os/"
                   "--repofrompath=app,$vault/AppStream/\$basearch/os/"
                   '--setopt=base.gpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-Rocky-9'
                   '--setopt=app.gpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-Rocky-9')
        fi
        if [[ "$1" == build ]]; then
            dnf -y install dnf-plugins-core
            dnf config-manager --set-enabled crb
            build=(git gcc gcc-c++ make pkgconf-pkg-config openssl-devel fuse3-devel)
        fi
        dnf -y install "${repos[@]}" fuse3 fuse3-libs binutils python3 "${build[@]}"
        rpm -q fuse3-libs glibc
        ;;
    ubuntu)
        if [[ "$1" == build ]]; then
            build=(git build-essential pkg-config libssl-dev libfuse3-dev ca-certificates)
        fi
        apt-get update
        DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends fuse3 binutils python3 "${build[@]}"
        dpkg-query -W 'libfuse3-*' libc6
        ;;
    *) exit 1 ;;
esac
shift
exec "$@"
