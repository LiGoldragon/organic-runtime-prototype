//! Written by hand: the bodies of the flow organism, and nothing else.
//! A wait points down: `open` asks the lock organism and waits.

use lock::LockName;

use crate::FlowName;
use crate::matrix::Memory;
use crate::organism::{Organs, Receptive};
use crate::signal::Output;

impl Receptive for Memory {
    async fn open(&mut self, organs: &Organs, flow_name: FlowName) -> Output {
        let lock_name = LockName(flow_name.0.clone());
        match organs.lock.ask(lock::signal::Input::Lock(lock_name)).await {
            Ok(lock::signal::Output::Locked(_)) => {
                self.flows.0.push(FlowName(flow_name.0.clone()));
                Output::Opened(flow_name)
            }
            _ => Output::Refused(flow_name),
        }
    }

    async fn close(&mut self, _organs: &Organs, flow_name: FlowName) -> Output {
        self.flows.0.retain(|held| held.0 != flow_name.0);
        Output::Closed(flow_name)
    }
}
