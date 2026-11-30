const DEFINES: &[(&str, &str)] = &[
    ("SQLITE_THREADSAFE", "2"),
    ("SQLITE_DEFAULT_MEMSTATUS", "0"),
    ("SQLITE_DEFAULT_WAL_SYNCHRONOUS", "1"),
    ("SQLITE_DQS", "0"),
    ("SQLITE_MAX_EXPR_DEPTH", "0"),
    ("SQLITE_LIKE_DOESNT_MATCH_BLOBS", "1"),
    ("SQLITE_OMIT_DEPRECATED", "1"),
    ("SQLITE_OMIT_SHARED_CACHE", "1"),
    ("SQLITE_OMIT_LOAD_EXTENSION", "1"),
    ("SQLITE_USE_ALLOCA", "1"),
    ("SQLITE_ENABLE_FTS5", "1"),
    ("SQLITE_ENABLE_MATH_FUNCTIONS", "1"),
    ("SQLITE_ENABLE_COLUMN_METADATA", "1"),
    ("SQLITE_ENABLE_PREUPDATE_HOOK", "1"),
];

const VECTOR_SOURCES: &[&str] = &[
    "vector/sqlite-vector.c",
    "vector/distance-cpu.c",
    "vector/distance-sse2.c",
    "vector/distance-neon.c",
    "vector/distance-rvv.c",
];

const AVX2_FLAGS: &[&str] = &["-mavx2", "-mfma", "-mf16c"];
const AVX512_FLAGS: &[&str] = &["-mavx512f", "-mavx512bw", "-mavx512vl", "-mavx512dq"];

fn vector_build() -> cc::Build {
    let mut build = cc::Build::new();
    build
        .include("sqlite")
        .include("vector")
        .define("SQLITE_CORE", None)
        .define("_GNU_SOURCE", None)
        .define("SQLITE_ENABLE_PREUPDATE_HOOK", None)
        .opt_level(3)
        .warnings(false);
    build
}

fn x86_flags(flags: &'static [&'static str]) -> &'static [&'static str] {
    let x86 = std::env::var("CARGO_CFG_TARGET_ARCH").is_ok_and(|arch| arch == "x86_64");
    if !x86 {
        return &[];
    }
    flags
}

fn compile_kernel(file: &str, flags: &[&str], name: &str) {
    let mut build = vector_build();
    build.file(file);
    for flag in flags {
        build.flag(flag);
    }
    build.compile(name);
}

fn main() {
    println!("cargo:rerun-if-changed=sqlite/sqlite3.c");
    println!("cargo:rerun-if-changed=sqlite/sqlite3.h");
    println!("cargo:rerun-if-changed=vector");
    println!("cargo:rerun-if-changed=build.rs");
    let mut vector = vector_build();
    vector.files(VECTOR_SOURCES);
    vector.compile("turbosqlite_vector");

    compile_kernel(
        "vector/distance-avx2.c",
        x86_flags(AVX2_FLAGS),
        "turbosqlite_vector_avx2",
    );
    compile_kernel(
        "vector/distance-avx512.c",
        x86_flags(AVX512_FLAGS),
        "turbosqlite_vector_avx512",
    );

    let mut build = cc::Build::new();
    build.file("sqlite/sqlite3.c").opt_level(3).warnings(false);
    for (name, value) in DEFINES {
        build.define(name, Some(*value));
    }
    build.compile("turbosqlite_sqlite3");
}
