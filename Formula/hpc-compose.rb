class HpcCompose < Formula
  desc "Compose-like specs for single-allocation Slurm jobs across HPC runtime backends"
  homepage "https://github.com/NicolasSchuler/hpc-compose"
  license "MIT"
  version "0.4.1"

  on_arm do
    url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.4.1/hpc-compose-v0.4.1-aarch64-apple-darwin.tar.gz"
    sha256 "0b5b2df3a045b66c44e414247bf00dc7ef2aa3b6b61659e3ef6edfc66c9db240"
  end

  on_intel do
    url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v0.4.1/hpc-compose-v0.4.1-x86_64-apple-darwin.tar.gz"
    sha256 "e0358ea26f3c30507ac612844c1cbe3ce4d160b93aed836151f91c044551f5c3"
  end

  def install
    bin.install "hpc-compose"
    man1.install Dir["share/man/man1/*.1"]
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/hpc-compose --version")
  end
end
