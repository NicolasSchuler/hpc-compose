class HpcCompose < Formula
  desc "Compose-like specs for single-allocation Slurm jobs across HPC runtime backends"
  homepage "https://github.com/NicolasSchuler/hpc-compose"
  license "MIT"
  version "0.4.1"

  on_macos do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.4.1/hpc-compose-v0.4.1-aarch64-apple-darwin.tar.gz"
      sha256 "0b5b2df3a045b66c44e414247bf00dc7ef2aa3b6b61659e3ef6edfc66c9db240"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.4.1/hpc-compose-v0.4.1-x86_64-apple-darwin.tar.gz"
      sha256 "e0358ea26f3c30507ac612844c1cbe3ce4d160b93aed836151f91c044551f5c3"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.4.1/hpc-compose-v0.4.1-aarch64-unknown-linux-musl.tar.gz"
      sha256 "5535df7d0600ab18474df4417fb7f20c5c24aa2298321cb45c75f6b5707af1fc"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.4.1/hpc-compose-v0.4.1-x86_64-unknown-linux-musl.tar.gz"
      sha256 "5a5f6a9c029e063bf4b82b2c3273ce226db623b7efe804bcd737f50b7a424b0c"
    end
  end

  def install
    bin.install "hpc-compose"
    man1.install Dir["share/man/man1/*.1"]
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/hpc-compose --version")
  end
end
