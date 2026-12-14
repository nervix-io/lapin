use crate::{
    ConnectionStatus, ErrorKind, consumer_buffer_limit::ConsumerBufferLimit,
    internal_rpc::InternalRPCHandle, killswitch::KillSwitch,
};
use async_rs::{Runtime, traits::*};
use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use tracing::error;

#[derive(Clone)]
pub(crate) struct Heartbeat<RK: RuntimeKit + Clone + Send + 'static> {
    connection_status: ConnectionStatus,
    consumer_buffers: ConsumerBufferLimit,
    killswitch: KillSwitch,
    runtime: Runtime<RK>,
    inner: Arc<Mutex<Inner>>,
}

impl<RK: RuntimeKit + Clone + Send + 'static> Heartbeat<RK> {
    pub(crate) fn new(
        connection_status: ConnectionStatus,
        runtime: Runtime<RK>,
        consumer_buffers: ConsumerBufferLimit,
    ) -> Self {
        let killswitch = Default::default();
        let inner = Default::default();
        Self {
            connection_status,
            consumer_buffers,
            killswitch,
            runtime,
            inner,
        }
    }

    pub(crate) fn set_timeout(&self, timeout: Duration) {
        self.lock_inner().timeout = Some(timeout);
    }

    pub(crate) fn killswitch(&self) -> KillSwitch {
        self.killswitch.clone()
    }

    pub(crate) fn start(&self, internal_rpc: InternalRPCHandle) {
        let heartbeat = self.clone();
        let poison = self.lock_inner().poison.clone();
        self.runtime.spawn(async move {
            while let Some(dur) = heartbeat.poll_timeout(&internal_rpc, &poison) {
                heartbeat.runtime.sleep(dur).await;
            }
        });
    }

    fn poll_timeout(
        &self,
        internal_rpc: &InternalRPCHandle,
        poison: &KillSwitch,
    ) -> Option<Duration> {
        if poison.killed() {
            return None;
        }

        if !self.connection_status.connected() {
            self.cancel();
            return None;
        }

        let mut inner = self.lock_inner();
        if self.consumer_buffers.holds_reads() {
            // The IO loop leaves the server's frames unread while a consumer is full: what it
            // does not read is not a silent server.
            inner.update_last_read();
        }
        inner.poll_timeout(internal_rpc, &self.killswitch)
    }

    pub(crate) fn update_last_write(&self) {
        self.lock_inner().update_last_write();
    }

    pub(crate) fn update_last_read(&self) {
        self.lock_inner().update_last_read();
    }

    pub(crate) fn cancel(&self) {
        self.lock_inner().cancel();
    }

    pub(crate) fn reset(&self) {
        self.killswitch.reset();
        self.lock_inner().reset();
    }

    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl<RK: RuntimeKit + Clone + Send + 'static> fmt::Debug for Heartbeat<RK> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Heartbeat").finish()
    }
}

struct Inner {
    last_read: Instant,
    last_write: Instant,
    timeout: Option<Duration>,
    poison: KillSwitch,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            last_read: Instant::now(),
            last_write: Instant::now(),
            timeout: None,
            poison: KillSwitch::default(),
        }
    }
}

impl Inner {
    fn poll_timeout(
        &mut self,
        internal_rpc: &InternalRPCHandle,
        killswitch: &KillSwitch,
    ) -> Option<Duration> {
        let timeout = self.timeout?;

        // The value stored in timeout is half the configured heartbeat value as the spec recommends to send heartbeats at twice the configured pace.
        // The specs tells us to close the connection after twice the configured interval has passed.
        if Instant::now().duration_since(self.last_read) > timeout.saturating_mul(4) {
            error!(
                "We haven't received anything from the server for too long, closing connection."
            );
            self.timeout = None;
            killswitch.kill();
            internal_rpc.set_connection_error(ErrorKind::MissingHeartbeatError.into());
            return None;
        }

        timeout
            .checked_sub(self.last_write.elapsed())
            .map(|timeout| timeout.max(Duration::from_millis(1)))
            .or_else(|| {
                // Update last_write so that if we cannot write to the socket yet, we don't enqueue countless heartbeats
                self.update_last_write();
                internal_rpc.send_heartbeat();
                Some(timeout)
            })
    }

    fn update_last_write(&mut self) {
        self.last_write = Instant::now();
    }

    fn update_last_read(&mut self) {
        self.last_read = Instant::now();
    }

    fn cancel(&mut self) {
        self.timeout = None;
        self.poison.kill();
    }

    fn reset(&mut self) {
        self.cancel();
        self.update_last_read();
        self.update_last_write();
        self.poison = KillSwitch::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ConnectionState, auth::DefaultAuthProvider, frames::Frames, internal_rpc::InternalRPC,
        runtime, secret_update::SecretUpdate, socket_state::SocketState, uri::AMQPUri,
    };
    use std::num::NonZeroUsize;

    #[test]
    fn frames_left_unread_for_a_full_consumer_are_not_a_silent_server() {
        let uri = AMQPUri::default();
        let status = ConnectionStatus::new(&uri);
        status.set_state(ConnectionState::Connected);
        let runtime = runtime::default_runtime().unwrap();
        let limit = ConsumerBufferLimit::new(NonZeroUsize::new(1), None);
        let heartbeat = Heartbeat::new(status.clone(), runtime.clone(), limit.clone());
        let secret_update = SecretUpdate::new(
            status.clone(),
            runtime.clone(),
            Arc::new(DefaultAuthProvider::new(&uri)),
        );
        let rpc = InternalRPC::new(
            runtime,
            heartbeat.clone(),
            secret_update,
            Frames::default(),
            SocketState::default().handle(),
        );
        let internal_rpc = rpc.handle();
        let poison = KillSwitch::default();
        heartbeat.set_timeout(Duration::from_millis(10));
        let long_ago = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("the clock reads more than a second");

        limit.hold();
        heartbeat.lock_inner().last_read = long_ago;
        assert!(heartbeat.poll_timeout(&internal_rpc, &poison).is_some());
        assert!(
            !heartbeat.killswitch().killed(),
            "the IO loop chose not to read; the server is not silent"
        );

        limit.release();
        heartbeat.lock_inner().last_read = long_ago;
        assert!(heartbeat.poll_timeout(&internal_rpc, &poison).is_none());
        assert!(
            heartbeat.killswitch().killed(),
            "a connection that reads and hears nothing for too long is closed as before"
        );
    }
}
