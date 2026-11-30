//! The names this crate had before 1.0 still compile, deprecated
//! (`design/52-API-Review-1.0.md`, R7).

use datalium_strata::context::RunOptions;
use datalium_strata_host::{RecoveryDriver, WakeDriver};

#[test]
#[allow(deprecated)]
fn the_drivers_with_config_is_with_run() {
    let _: WakeDriver = WakeDriver::new().with_config(RunOptions::new());
    let _: RecoveryDriver = RecoveryDriver::new().with_config(RunOptions::new());
}

#[test]
#[allow(deprecated)]
fn reservation_settings_is_slot_reservation_settings() {
    let old: datalium_strata_host::ReservationSettings = Default::default();
    let _: datalium_strata_host::SlotReservationSettings = old;
}
