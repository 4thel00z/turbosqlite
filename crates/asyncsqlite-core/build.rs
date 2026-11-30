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
];

fn main() {
    println!("cargo:rerun-if-changed=sqlite/sqlite3.c");
    println!("cargo:rerun-if-changed=sqlite/sqlite3.h");
    println!("cargo:rerun-if-changed=build.rs");
    let mut build = cc::Build::new();
    build.file("sqlite/sqlite3.c").opt_level(3).warnings(false);
    for (name, value) in DEFINES {
        build.define(name, Some(*value));
    }
    build.compile("asyncsqlite_sqlite3");
}
