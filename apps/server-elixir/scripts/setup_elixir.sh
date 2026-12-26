#!/usr/bin/env bash
set -euo pipefail

OTP_VERSION="OTP-27.3.4.9"
ELIXIR_VERSION="v1.18.6-otp-27"

if command -v elixir >/dev/null 2>&1 && elixir --version | grep -q "Elixir 1.18.6"; then
  echo "Elixir 1.18.6 already installed."
  exit 0
fi

apt-get update -qq
apt-get install -y -qq unzip libncurses6 libssl3 libtinfo6 libstdc++6

mkdir -p /usr/local/otp /usr/local/elixir
curl -sSL "https://builds.hex.pm/builds/otp/ubuntu-22.04/${OTP_VERSION}.tar.gz" | tar -xz --strip-components=1 -C /usr/local/otp
/usr/local/otp/Install -minimal /usr/local/otp

curl -sSL "https://builds.hex.pm/builds/elixir/${ELIXIR_VERSION}.zip" -o /tmp/elixir.zip
unzip -q /tmp/elixir.zip -d /usr/local/elixir
rm -f /tmp/elixir.zip

ln -sf /usr/local/otp/bin/erl /usr/local/otp/bin/erlc /usr/local/otp/bin/epmd /usr/local/otp/bin/escript /usr/local/bin/
ln -sf /usr/local/elixir/bin/elixir /usr/local/elixir/bin/elixirc /usr/local/elixir/bin/iex /usr/local/elixir/bin/mix /usr/local/bin/

elixir --version
