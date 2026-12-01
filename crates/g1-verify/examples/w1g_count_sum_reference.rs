//! W1-G paired reference results for independent PostgreSQL comparison.
#[path = "../../rock-algebra/tests/w1g_count_sum.rs"]
mod replay;

fn main() {
    for cut in replay::reference_cuts() {
        println!("{cut}");
    }
}
