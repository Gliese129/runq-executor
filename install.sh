#!/bin/sh
set -eu

repository="${RUNQD_REPOSITORY:-Gliese129/runq-executor}"
version="${RUNQD_VERSION:-latest}"

case "$(uname -s)" in
  Linux) os=linux ;;
  *) echo "runqd releases currently support Linux only" >&2; exit 1 ;;
esac

case "$(uname -m)" in
  x86_64|amd64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

if [ -n "${RUNQD_INSTALL_DIR:-}" ]; then
  install_dir=$RUNQD_INSTALL_DIR
elif [ -w /usr/local/bin ]; then
  install_dir=/usr/local/bin
else
  install_dir="${HOME}/.local/bin"
fi

asset="runqd_${os}_${arch}.tar.gz"
if [ "$version" = latest ]; then
  release_url="https://github.com/${repository}/releases/latest/download"
else
  case "$version" in v*) tag=$version ;; *) tag="v${version}" ;; esac
  release_url="https://github.com/${repository}/releases/download/${tag}"
fi

temporary=$(mktemp -d "${TMPDIR:-/tmp}/runqd-install.XXXXXX")
staged=
cleanup() {
  rm -rf "$temporary"
  if [ -n "$staged" ]; then
    rm -f "$staged"
  fi
}
trap cleanup EXIT HUP INT TERM

download() {
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$1" -o "$2"
  elif command -v wget >/dev/null 2>&1; then
    wget -q "$1" -O "$2"
  else
    echo "curl or wget is required" >&2
    exit 1
  fi
}

download "${release_url}/${asset}" "${temporary}/${asset}"
download "${release_url}/checksums.txt" "${temporary}/checksums.txt"

expected=$(awk -v name="$asset" '$2 == name {print $1}' "${temporary}/checksums.txt")
if [ -z "$expected" ]; then
  echo "checksum for ${asset} is missing" >&2
  exit 1
fi
if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "${temporary}/${asset}" | awk '{print $1}')
elif command -v shasum >/dev/null 2>&1; then
  actual=$(shasum -a 256 "${temporary}/${asset}" | awk '{print $1}')
else
  echo "sha256sum or shasum is required" >&2
  exit 1
fi
if [ "$actual" != "$expected" ]; then
  echo "checksum verification failed for ${asset}" >&2
  exit 1
fi

tar -xzf "${temporary}/${asset}" -C "$temporary" runqd
mkdir -p "$install_dir"
staged="${install_dir}/.runqd.new.$$"
cp "${temporary}/runqd" "$staged"
chmod 0755 "$staged"
mv -f "$staged" "${install_dir}/runqd"
staged=

echo "installed runqd to ${install_dir}/runqd"
echo "the daemon was not started; run 'runqd serve' or configure your service manager"
