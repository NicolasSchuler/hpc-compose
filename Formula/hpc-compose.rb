class HpcCompose < Formula
  desc "Compose-like specs for single-allocation Slurm jobs across HPC runtime backends"
  homepage "https://github.com/NicolasSchuler/hpc-compose"
  license "MIT"
  version "0.5.1"

  on_macos do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.1/hpc-compose-v0.5.1-aarch64-apple-darwin.tar.gz"
      sha256 "19507af1fb0b0784f52eae83cabd98c54d231e84cd5a403c18d14351c514e29b"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.1/hpc-compose-v0.5.1-x86_64-apple-darwin.tar.gz"
      sha256 "70d69761cc8c9656e5673902c9472e2c2726f423fa7c4054aa5a325695bcbf55"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.1/hpc-compose-v0.5.1-aarch64-unknown-linux-musl.tar.gz"
      sha256 "557d9e18bcedac9123ebf07b40f3c830e274211658e353865048f8c7bcfd2b05"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.1/hpc-compose-v0.5.1-x86_64-unknown-linux-musl.tar.gz"
      sha256 "8a9f46087c68213478bb86f620f040c4a96cc208042c442dda653bd16ff25840"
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
