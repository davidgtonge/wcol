//! Builds Google's snappy from `SNAPPY_SRC`, if set (a checkout of github.com/google/snappy), once per
//! compiler in `SNAPPY_CXX` (comma-separated, default `c++`) and target: the engine's own
//! (generic) and this CPU's (`native`). Each build gets its own namespace and entry point, and
//! `cpp.rs` lists them.
use std::{env, fmt::Write, fs, path::PathBuf};

const CONFIG: &str = r#"#ifndef SNAPPY_LAB_CONFIG_H_
#define SNAPPY_LAB_CONFIG_H_
// As snappy's CMake checks find them, from what the compiler targets.
#define HAVE_ATTRIBUTE_ALWAYS_INLINE 1
#define HAVE_BUILTIN_CTZ 1
#define HAVE_BUILTIN_EXPECT 1
#define HAVE_BUILTIN_PREFETCH 1
#define HAVE_FUNC_MMAP 1
#define HAVE_FUNC_SYSCONF 1
#define HAVE_LIBLZO2 0
#define HAVE_LIBZ 0
#define HAVE_LIBLZ4 0
#define HAVE_SYS_MMAN_H 1
#define HAVE_SYS_RESOURCE_H 1
#define HAVE_SYS_TIME_H 1
#define HAVE_SYS_UIO_H 1
#define HAVE_UNISTD_H 1
#define HAVE_WINDOWS_H 0
#if defined(__SSSE3__)
#define SNAPPY_HAVE_SSSE3 1
#else
#define SNAPPY_HAVE_SSSE3 0
#endif
#if defined(__SSE4_2__)
#define SNAPPY_HAVE_X86_CRC32 1
#else
#define SNAPPY_HAVE_X86_CRC32 0
#endif
#if defined(__BMI2__)
#define SNAPPY_HAVE_BMI2 1
#else
#define SNAPPY_HAVE_BMI2 0
#endif
#if defined(__ARM_NEON)
#define SNAPPY_HAVE_NEON 1
#else
#define SNAPPY_HAVE_NEON 0
#endif
#if defined(__ARM_FEATURE_CRC32) && defined(__ARM_NEON)
#define SNAPPY_HAVE_NEON_CRC32 1
#else
#define SNAPPY_HAVE_NEON_CRC32 0
#endif
#define SNAPPY_RVV_1 0
#define SNAPPY_RVV_0_7 0
#define SNAPPY_IS_BIG_ENDIAN 0
#endif
"#;

fn main() {
    println!("cargo:rerun-if-env-changed=SNAPPY_SRC");
    println!("cargo:rerun-if-env-changed=SNAPPY_CXX");
    println!("cargo:rerun-if-changed=shim.cc");
    let out = PathBuf::from(env::var("OUT_DIR").unwrap());
    // Without a checkout, no C++ decoders: for local cachegrind runs of the Rust ones.
    let Ok(src) = env::var("SNAPPY_SRC").map(PathBuf::from) else {
        let none = "/// No build of Google's snappy (SNAPPY_SRC unset).\npub static CPP: &[(&str, unsafe extern \"C\" fn(*const u8, usize, *mut u8) -> i32)] = &[];\n";
        fs::write(out.join("cpp.rs"), none).unwrap();
        return;
    };
    let include = out.join("include");
    fs::create_dir_all(&include).unwrap();
    fs::write(include.join("config.h"), CONFIG).unwrap();
    let public = fs::read_to_string(src.join("snappy-stubs-public.h.in"))
        .unwrap()
        .replace("${HAVE_SYS_UIO_H_01}", "1")
        .replace("${PROJECT_VERSION_MAJOR}", "1")
        .replace("${PROJECT_VERSION_MINOR}", "3")
        .replace("${PROJECT_VERSION_PATCH}", "1");
    fs::write(include.join("snappy-stubs-public.h"), public).unwrap();

    let native = match env::var("CARGO_CFG_TARGET_ARCH").unwrap().as_str() {
        "x86_64" => "-march=native",
        _ => "-mcpu=native",
    };
    let compilers = env::var("SNAPPY_CXX").unwrap_or_else(|_| "c++".into());
    let mut list = String::new();
    let mut externs = String::new();
    for cxx in compilers.split(',') {
        let short = match cxx {
            "g++" | "c++" => "gcc".to_string(),
            other => other.trim_end_matches("++").replace(['-', '.', '+'], "_"),
        };
        for target in ["generic", "native"] {
            let id = format!("{short}_{target}");
            let mut build = cc::Build::new();
            build
                .cpp(true)
                .compiler(cxx)
                .std("c++17")
                .opt_level(3)
                .warnings(false)
                .include(&include)
                .include(&src)
                .define("HAVE_CONFIG_H", "1")
                .define("NDEBUG", None)
                .define("snappy", format!("snappy_{id}").as_str())
                .define("SHIM", format!("wcol_snappy_{id}").as_str())
                .files(["snappy.cc", "snappy-sinksource.cc", "snappy-stubs-internal.cc"].map(|f| src.join(f)))
                .file("shim.cc");
            if target == "native" {
                build.flag(native);
            }
            build.compile(&format!("snappy_{id}"));
            let name = format!("cpp-{}{}", short.replace('_', "-"), if target == "native" { "-native" } else { "" });
            writeln!(externs, "    fn wcol_snappy_{id}(input: *const u8, n: usize, out: *mut u8) -> i32;").unwrap();
            writeln!(list, "    (\"{name}\", wcol_snappy_{id}),").unwrap();
        }
    }
    let rust = format!(
        "extern \"C\" {{\n{externs}}}\n\n/// Each build of Google's snappy: its name, and its RawUncompress.\npub static CPP: &[(&str, unsafe extern \"C\" fn(*const u8, usize, *mut u8) -> i32)] = &[\n{list}];\n"
    );
    fs::write(out.join("cpp.rs"), rust).unwrap();
}
