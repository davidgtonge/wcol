import re,sys
root=sys.argv[1]+"/rust/wcol/src/"
def sub(path, pairs):
    p=root+path; t=open(p).read()
    for a,b in pairs:
        assert t.count(a)==1,(path,a,t.count(a)); t=t.replace(a,b)
    open(p,"w").write(t)
open(root+"marks.rs","w").write('''
use std::sync::Mutex;
static MARKS: Mutex<Vec<(&'static str, f64, i64)>> = Mutex::new(Vec::new());
pub fn now() -> f64 {
    let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) };
    t.tv_sec as f64 * 1e3 + t.tv_nsec as f64 / 1e6
}
pub fn mark(name: &'static str) {
    let flt = unsafe { let mut u: libc::rusage = std::mem::zeroed(); libc::getrusage(libc::RUSAGE_SELF, &mut u); u.ru_minflt as i64 };
    MARKS.lock().unwrap().push((name, now(), flt));
}
pub fn dump() {
    let t0: f64 = std::env::var("LAUNCHED_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0.0);
    let mut out = String::new();
    for (name, at, flt) in MARKS.lock().unwrap().iter() { out += &format!("MARK {name} {:.4} {flt}\\n", at - t0); }
    eprint!("{out}");
}
''')
t=open(root+"lib.rs").read(); open(root+"lib.rs","w").write(t.rstrip("\n")+"\npub mod marks;\n")
sub("bin/native_run.rs",[
 ("fn main() {\n    let ran = parse_args().and_then(|args| {","fn main() {\n    wcol::marks::mark(\"main\");\n    let ran = parse_args().and_then(|args| {\n        wcol::marks::mark(\"args\");"),
 ("    if let Err(why) = ran {","    wcol::marks::mark(\"freed\");\n    wcol::marks::dump();\n    if let Err(why) = ran {"),
 ("    let started = Instant::now();\n","    let started = Instant::now();\n    wcol::marks::mark(\"thp\");\n"),
 ("    let executor = match args.threads {","    wcol::marks::mark(\"footer_parsed\");\n    let executor = match args.threads {"),
 ("    let ran = run_job(","    wcol::marks::mark(\"planned\");\n    let ran = run_job("),
 ("    writeln!(out, \"{}\", ran.json)","    wcol::marks::mark(\"json\");\n    writeln!(out, \"{}\", ran.json)"),
 ("    let ms = started","    wcol::marks::mark(\"written\");\n    let ms = started"),
])
sub("native_job.rs",[
 ("    let (n, bytes) = footer_bytes(file).map_err(|err| err.to_string())?;","    crate::marks::mark(\"body\");\n    let (n, bytes) = footer_bytes(file).map_err(|err| err.to_string())?;\n    crate::marks::mark(\"footer_read\");"),
])
sub("run_native/mod.rs",[
 ("    let prepared = prepare(exec, budget, executor, sink)?;","    let prepared = prepare(exec, budget, executor, sink)?;\n    crate::marks::mark(\"prepared\");"),
 ("    finish_run(tasks, waited, memory)\n}\n\n/// Time threads","    crate::marks::mark(\"joined\");\n    finish_run(tasks, waited, memory)\n}\n\n/// Time threads"),
])
# `threads`, or `count` once a run starts only the threads it has work for.
most="count" if "start_threads(scope, &shared, count, events)" in open(root+"run_native/threads.rs").read() else "threads"
sub("run_native/threads.rs",[
 ("        if let Err(why) = start_threads(scope, &shared, %s, events) {"%most,"        let started = start_threads(scope, &shared, %s, events);\n        crate::marks::mark(\"threads_started\");\n        if let Err(why) = started {"%most),
 ("        state.running += 1;\n        drop(state);\n        let mut task = match take_task(&mut slot) {","        state.running += 1;\n        drop(state);\n        if matches!(slot, Slot::Unopened(_)) { crate::marks::mark(\"task_opening\"); }\n        let opened = matches!(slot, Slot::Unopened(_));\n        let taken = take_task(&mut slot);\n        if opened { crate::marks::mark(\"task_opened\"); }\n        let mut task = match taken {"),
 ("            if state.unfinished == 0 {","            crate::marks::mark(\"task_ended\");\n            if state.unfinished == 0 {\n                crate::marks::mark(\"all_ended\");"),
])
