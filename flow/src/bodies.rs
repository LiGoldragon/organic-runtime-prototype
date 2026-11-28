//! Written by hand: the bodies of the flow organism, and nothing else.
//! A wait points down: `open` and `close` ask the lock organism and wait.

use lock::signal::LockName;

use crate::matrix::{Flow, Memory};
use crate::organism::{Organs, Receptive};
use crate::signal::{FlowName, Output};

impl Receptive for Memory {
    async fn open(&mut self, organs: &Organs, flow_name: FlowName) -> Output {
        let lock_name = LockName(flow_name.0.clone());
        match organs.lock.ask(lock::signal::Input::Lock(lock_name)).await {
            Ok(lock::signal::Output::Locked(lock_id)) => {
                self.flows.0.push(Flow {
                    flow_name: FlowName(flow_name.0.clone()),
                    lock_id,
                });
                Output::Opened(flow_name)
            }
            _ => Output::Refused(flow_name),
        }
    }

    async fn close(&mut self, organs: &Organs, flow_name: FlowName) -> Output {
        let Some(position) = self
            .flows
            .0
            .iter()
            .position(|flow| flow.flow_name.0 == flow_name.0)
        else {
            return Output::Refused(flow_name);
        };
        let flow = self.flows.0.remove(position);
        match organs
            .lock
            .ask(lock::signal::Input::Release(flow.lock_id))
            .await
        {
            Ok(lock::signal::Output::Released(_)) => Output::Closed(flow_name),
            _ => Output::Refused(flow_name),
        }
    }
}
