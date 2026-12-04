//! Internal hooks for W1 unit tests and explicitly instrumented verification builds.
use std::cell::Cell;

#[derive(Clone, Copy, Debug, Default)]
pub struct Counts {
    pub visits: usize,
    pub probes: usize,
    pub matches: usize,
    pub copied_bytes: usize,
    pub possible_move_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
pub enum Control {
    Indexed,
    Scan,
    Copy,
    #[cfg(any(test, rockstream_w1_ladder))]
    AggregateScan,
    #[cfg(any(test, rockstream_w1_ladder))]
    AggregateCopy,
}

thread_local! {
    static COUNTS: Cell<Counts> = Cell::default();
    static CONTROL: Cell<Control> = const { Cell::new(Control::Indexed) };
}
#[cfg(any(test, rockstream_w1_ladder))]
pub(crate) fn control() -> Control {
    CONTROL.with(Cell::get)
}
pub fn reset() {
    COUNTS.with(|slot| slot.set(Counts::default()));
}
pub fn set_control(control: Control) {
    CONTROL.with(|slot| slot.set(control));
}
pub fn snapshot() -> Counts {
    COUNTS.with(Cell::get)
}
pub(crate) fn scan_if_enabled(join: &crate::JoinEngine<'_>) {
    match CONTROL.with(Cell::get) {
        Control::Indexed => (),
        Control::Scan => join.scan_rows(false),
        Control::Copy => join.scan_rows(true),
        #[cfg(any(test, rockstream_w1_ladder))]
        Control::AggregateScan | Control::AggregateCopy => (),
    }
}
pub(crate) fn record(update: impl FnOnce(&mut Counts)) {
    COUNTS.with(|slot| {
        let mut counts = slot.get();
        update(&mut counts);
        slot.set(counts);
    });
}
