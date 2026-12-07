use crossbeam_channel::{unbounded, Receiver, Sender};
use std::any::Any;
use std::marker::{self, PhantomData};

// Role index used to route messages in the channel arrays.
pub trait Role {
    const ID: usize;
}

// The three session roles.
pub struct RoleA;
pub struct RoleB;
pub struct RoleC;

impl Role for RoleA {
    const ID: usize = 0;
}
impl Role for RoleB {
    const ID: usize = 1;
}
impl Role for RoleC {
    const ID: usize = 2;
}

// Local protocol steps for a single role.
pub struct Send<To: Role, A, P>(PhantomData<fn() -> (To, A, P)>);
pub struct Recv<From: Role, A, P>(PhantomData<fn() -> (From, A, P)>);
pub struct End;

// Global protocol step: `From` sends `A` to `To`, then continues as `P`.
pub struct Msg<From: Role, To: Role, A, P>(PhantomData<fn() -> (From, To, A, P)>);

// Projects a global protocol onto role `R`.
pub trait Project<R: Role> {
    type Local;
}

impl<R: Role> Project<R> for End {
    type Local = End;
}

// Generates `Project` impls for distinct role pairs (self-messaging won't compile).
macro_rules! project {
    ($x:ident; send $to:ident) => {
        impl<A, P: Project<$x>> Project<$x> for Msg<$x, $to, A, P> {
            type Local = Send<$to, A, <P as Project<$x>>::Local>;
        }
    };
    ($x:ident; recv $from:ident) => {
        impl<A, P: Project<$x>> Project<$x> for Msg<$from, $x, A, P> {
            type Local = Recv<$from, A, <P as Project<$x>>::Local>;
        }
    };
    ($x:ident; skip $f:ident $t:ident) => {
        impl<A, P: Project<$x>> Project<$x> for Msg<$f, $t, A, P> {
            type Local = <P as Project<$x>>::Local;
        }
    };
}

// RoleA projections.
project!(RoleA; send RoleB);
project!(RoleA; send RoleC);
project!(RoleA; recv RoleB);
project!(RoleA; recv RoleC);
project!(RoleA; skip RoleB RoleC);
project!(RoleA; skip RoleC RoleB);

// RoleB projections.
project!(RoleB; send RoleA);
project!(RoleB; send RoleC);
project!(RoleB; recv RoleA);
project!(RoleB; recv RoleC);
project!(RoleB; skip RoleA RoleC);
project!(RoleB; skip RoleC RoleA);

// RoleC projections.
project!(RoleC; send RoleA);
project!(RoleC; send RoleB);
project!(RoleC; recv RoleA);
project!(RoleC; recv RoleB);
project!(RoleC; skip RoleA RoleB);
project!(RoleC; skip RoleB RoleA);

// Type-erased payload sent over channels.
pub enum Message {
    Data(Box<dyn Any + marker::Send>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    TypeMismatch,
    InvalidRole,
    Disconnected,
}

// Session endpoint for role `R` at protocol step `P`.
#[must_use = "session endpoints should be used to complete the protocol"]
pub struct Channel<R: Role, P>(
    [Option<Sender<Message>>; 3],
    [Option<Receiver<Message>>; 3],
    PhantomData<fn() -> (R, P)>,
);

// Creates pairwise channels and returns each role's projected endpoint.
pub fn new_session<G>() -> (
    Channel<RoleA, <G as Project<RoleA>>::Local>,
    Channel<RoleB, <G as Project<RoleB>>::Local>,
    Channel<RoleC, <G as Project<RoleC>>::Local>,
)
where
    G: Project<RoleA> + Project<RoleB> + Project<RoleC>,
{
    let (s_ab, r_ab) = unbounded();
    let (s_ba, r_ba) = unbounded();
    let (s_ac, r_ac) = unbounded();
    let (s_ca, r_ca) = unbounded();
    let (s_bc, r_bc) = unbounded();
    let (s_cb, r_cb) = unbounded();

    let c1 = Channel(
        [None, Some(s_ab), Some(s_ac)],
        [None, Some(r_ba), Some(r_ca)],
        PhantomData,
    );
    let c2 = Channel(
        [Some(s_ba), None, Some(s_bc)],
        [Some(r_ab), None, Some(r_cb)],
        PhantomData,
    );
    let c3 = Channel(
        [Some(s_ca), Some(s_cb), None],
        [Some(r_ac), Some(r_bc), None],
        PhantomData,
    );

    (c1, c2, c3)
}

impl<R: Role> Channel<R, End> {
    pub fn close(self) {
        drop(self);
    }
}

// Sends `v` to `To` and transitions to `P`.
impl<R: Role, To: Role, P, A> Channel<R, Send<To, A, P>> {
    pub fn send(self, v: A) -> Result<Channel<R, P>, Error>
    where
        A: marker::Send + 'static,
    {
        let tx = self.0[To::ID].as_ref().ok_or(Error::InvalidRole)?;
        tx.send(Message::Data(Box::new(v)))
            .map_err(|_| Error::Disconnected)?;
        Ok(Channel(self.0, self.1, PhantomData))
    }
}

// Receives `A` from `From` and transitions to `P`.
impl<R: Role, From: Role, P, A> Channel<R, Recv<From, A, P>> {
    pub fn recv(self) -> Result<(Channel<R, P>, A), Error>
    where
        A: marker::Send + 'static,
    {
        let rx = self.1[From::ID].as_ref().ok_or(Error::InvalidRole)?;
        let msg = rx.recv().map_err(|_| Error::Disconnected)?;

        let v = match msg {
            Message::Data(x) => *x.downcast::<A>().map_err(|_| Error::TypeMismatch)?,
        };

        Ok((Channel(self.0, self.1, PhantomData), v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    // 3-party ring: A -> B -> C -> A.
    #[test]
    fn ring() {
        type Protocol =
            Msg<RoleA, RoleB, i32, Msg<RoleB, RoleC, i32, Msg<RoleC, RoleA, bool, End>>>;
        let (c1, c2, c3) = new_session::<Protocol>();
        let n = 42;

        let t1 = thread::spawn(move || {
            let c1 = c1.send(n).unwrap();
            let (c1, ok) = c1.recv().unwrap();
            assert!(ok);
            c1.close();
        });
        let t2 = thread::spawn(move || {
            let (c2, x) = c2.recv().unwrap();
            c2.send(x * 2).unwrap().close();
        });

        let (c3, doubled) = c3.recv().unwrap();
        assert_eq!(doubled, n * 2);
        c3.send(true).unwrap().close();

        t1.join().unwrap();
        t2.join().unwrap();
    }

    // Verifies out-of-order arrivals are buffered per sender channel.
    #[test]
    fn c_before_a_is_buffered() {
        type Protocol = Msg<RoleA, RoleB, i32, Msg<RoleC, RoleB, bool, End>>;
        let (a, b, c) = new_session::<Protocol>();
        c.send(true).unwrap().close();
        a.send(7).unwrap().close();
        let (b, x) = b.recv().unwrap();
        let (b, y) = b.recv().unwrap();
        b.close();
        assert_eq!((x, y), (7, true));
    }
}
