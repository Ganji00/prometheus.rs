// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Build script compiling vendored Prometheus Remote Write 2.0 protobuf definitions.

use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let proto_root = manifest_dir.join("proto");
    let proto_file = proto_root.join("io/prometheus/write/v2/types.proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());

    // Compile with pure-Rust protox so builds and CI do not require an external protoc binary.
    let fds = protox::compile([&proto_file], [&proto_root])
        .expect("failed to compile Remote Write 2.0 proto with protox");

    prost_build::Config::new()
        .compile_fds(fds)
        .expect("failed to generate Rust types from Remote Write 2.0 FileDescriptorSet");
}
