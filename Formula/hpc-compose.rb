class HpcCompose < Formula
  desc "Compose-like specs for single-allocation Slurm jobs across HPC runtime backends"
  homepage "https://github.com/NicolasSchuler/hpc-compose"
  license "MIT"

  livecheck do
    url :stable
    strategy :github_latest
  end

  on_macos do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.2/hpc-compose-v0.5.2-aarch64-apple-darwin.tar.gz"
      sha256 "f8b0bab8bc4d26a8f8daff946486cbfb387679ad064fd5fe1ea558bbc81f093d"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.2/hpc-compose-v0.5.2-x86_64-apple-darwin.tar.gz"
      sha256 "4d07d5a40bb23a1fa87671155d37de164d252231313aaef14c9bd9b38bd6bd0d"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.2/hpc-compose-v0.5.2-aarch64-unknown-linux-musl.tar.gz"
      sha256 "e276c496e2ef89b9d08754babcc8d347fbdf8d04f9035205d549fd9c72ef9d0d"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.5.2/hpc-compose-v0.5.2-x86_64-unknown-linux-musl.tar.gz"
      sha256 "9216b58c94aaeada40b7752606bb55ffaaf5e7107409c255adc7feee6c911ec2"
    end
  end

  def install
    bin.install "hpc-compose"
    man1.install Dir["share/man/man1/*.1"]
    pkgshare.install "examples" if File.directory?("examples")
    generate_completions_from_executable(bin/"hpc-compose", "completions")
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/hpc-compose --version")
  end
end
