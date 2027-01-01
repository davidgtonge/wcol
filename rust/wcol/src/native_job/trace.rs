//! LAB, never merged: each step's plan and time, where WCOL_TRACE is set.
macro_rules! trace { ($($arg:tt)*) => { if std::env::var_os("WCOL_TRACE").is_some() { eprintln!($($arg)*) } } }
pub(crate) use trace;
use std::time::Instant;
use wcol_plan::plan::{ExecutionPlan, TaskProgram};
pub struct Graph(Instant);
fn cut(text: String, most: usize) -> String { let s: String = text.chars().take(most).collect(); s }
impl Graph {
    pub fn of(exec: &ExecutionPlan) -> Self {
        let most = std::env::var("CUT").ok().and_then(|n| n.parse().ok()).unwrap_or(500);
        if let (ExecutionPlan::Graph(graph), true) = (exec, std::env::var_os("WCOL_TRACE").is_some()) {
            let mut last = String::new();
            let mut count = 0;
            for task in &graph.tasks {
                let text = match &task.program {
                    TaskProgram::Scan(scan) => {
                        let names: Vec<_> = scan.catalog.iter().map(|c| c.name.as_str()).collect();
                        let mut read: Vec<u32> = scan.source.input.row_groups().iter().flat_map(|g| g.chunks.iter().map(|c| c.column)).collect();
                        read.sort(); read.dedup();
                        let read: Vec<_> = read.iter().map(|&c| names[c as usize]).collect();
                        format!("scan reads {read:?}\n      computes {}\n      keeps {}\n      gives {}", cut(format!("{:?}", scan.computed), most), cut(format!("{:?}", scan.filter), most), cut(format!("{:?}", scan.output), most))
                    }
                    TaskProgram::Join(join) => format!("join {:?} keys {:?}\n      computes {}\n      keeps {}\n      gives {}", join.kind, join.keys, cut(format!("{:?}", join.computed), most), cut(format!("{:?}", join.filter), most), cut(format!("{:?}", join.output), most)),
                    TaskProgram::Reducer(reduce) => format!("reduce {}", cut(format!("{reduce:?}"), most / 2)),
                    TaskProgram::Finaliser(end) => format!("finalise {}", cut(format!("{end:?}"), most / 2)),
                };
                if text.lines().next() == last.lines().next() { count += 1; continue; }
                if !last.is_empty() { trace!("   {count} x {last}"); }
                (last, count) = (text, 1);
            }
            trace!("   {count} x {last}");
        }
        Self(Instant::now())
    }
}
impl Drop for Graph {
    fn drop(&mut self) { trace!("== {:.1} ms\n", self.0.elapsed().as_secs_f64() * 1e3); }
}
