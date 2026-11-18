/*
 *
 * Copyright 2026 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

//! Work for LB policies: payloads, where they go, and scheduling calls to a
//! policy's `work` method.
//!
//! The channel delivers all LB work to the root policy.  Each [`Work`] item
//! carries its destination, a [`WorkRoute`], separately from its payload, a
//! [`WorkData`].  A parent policy reads the next step of the destination with
//! [`Work::next_hop`] (or checks [`Work::is_within`] a child's route) and
//! passes the item on, unchanged, to that child.

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// A dynamic payload passed between [`WorkScheduler::schedule_work`] and its
/// associated policy's [`work`](crate::client::load_balancing::LbPolicy::work)
/// method.
///
/// Holds any `Send + Debug` value, which the receiving policy recovers with
/// [`WorkData::downcast`] and similar methods.
pub struct WorkData(Box<dyn Payload>);

/// What a WorkData can hold: `Any`, plus `Debug` so the payload can be
/// printed.
trait Payload: Any + Send + Debug {}

impl<T: Any + Send + Debug> Payload for T {}

impl WorkData {
    /// Creates a WorkData holding `data`.
    pub fn new<T: Any + Send + Debug>(data: T) -> Self {
        Self(Box::new(data))
    }

    /// Returns true if this holds a `T`.
    pub fn is<T: Any>(&self) -> bool {
        (&*self.0 as &dyn Any).is::<T>()
    }

    /// Returns the `T` this holds, or this WorkData unchanged if it holds
    /// something else.
    pub fn downcast<T: Any>(self) -> Result<T, Self> {
        if !self.is::<T>() {
            return Err(self);
        }
        let data: Box<dyn Any> = self.0;
        Ok(*data.downcast::<T>().expect("checked by is"))
    }

    /// Returns a reference to the `T` this holds, if it holds one.
    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        (&*self.0 as &dyn Any).downcast_ref::<T>()
    }

    /// Returns a mutable reference to the `T` this holds, if it holds one.
    pub fn downcast_mut<T: Any>(&mut self) -> Option<&mut T> {
        (&mut *self.0 as &mut dyn Any).downcast_mut::<T>()
    }
}

impl Debug for WorkData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Identifies one child of a parent policy, within that parent.
///
/// The parent chooses the value.  It must not give the same value to a
/// different child for as long as the parent exists, since work for a removed
/// child may still be in flight.  A counter is the simplest way to ensure
/// that.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ChildId(pub u64);

/// Where a policy is in the channel's policy tree: the [`ChildId`]s from the
/// root policy down to it.  The root policy's route is empty.
///
/// Routes are built top-down: only the channel (and tests) create a root
/// route, and a parent creates each child's route with [`WorkRoute::child`].
/// A parent that passes all of its work through to a single child may give
/// that child its own route instead.
///
/// Clones are cheap.
#[derive(Clone, PartialEq, Eq)]
pub struct WorkRoute {
    path: Arc<[ChildId]>,
}

impl WorkRoute {
    /// Creates the route of the root policy.
    pub(crate) fn root() -> Self {
        Self { path: Arc::new([]) }
    }

    /// Returns the route of the child of this route's policy identified by
    /// `id`.
    pub fn child(&self, id: ChildId) -> Self {
        let mut path = self.path.to_vec();
        path.push(id);
        Self { path: path.into() }
    }

    /// Returns true if this route is `other` or a route below it.
    fn is_within(&self, other: &WorkRoute) -> bool {
        self.path.starts_with(&other.path)
    }
}

impl Debug for WorkRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.path.iter().map(|id| id.0))
            .finish()
    }
}

/// A call into an LB policy's `work` method: the policy it is for, and its
/// payload.
#[derive(Debug)]
pub struct Work {
    to: WorkRoute,
    data: Option<WorkData>,
}

impl Work {
    /// Creates work for the policy at `to`.
    pub fn new(to: WorkRoute, data: Option<WorkData>) -> Self {
        Self { to, data }
    }

    /// Returns the route of the policy this work is for.
    pub fn to(&self) -> &WorkRoute {
        &self.to
    }

    /// For the policy at `me`: returns the child this work goes to (or through)
    /// next, or `None` if it is for `me` itself.
    ///
    /// `me` must be on the way to this work's destination.
    pub fn next_hop(&self, me: &WorkRoute) -> Option<ChildId> {
        debug_assert!(
            self.is_within(me),
            "work for {:?} delivered to {:?}",
            self.to,
            me
        );
        self.to.path.get(me.path.len()).copied()
    }

    /// Returns true if this work is for the policy at `route` or a policy
    /// below it.
    pub fn is_within(&self, route: &WorkRoute) -> bool {
        self.to.is_within(route)
    }

    /// Returns the payload.
    pub fn data(&self) -> Option<&WorkData> {
        self.data.as_ref()
    }

    /// Returns the payload, consuming this Work.
    pub fn into_data(self) -> Option<WorkData> {
        self.data
    }

    /// Returns the payload if it is a `T`, or this Work unchanged otherwise.
    pub fn downcast<T: Any>(self) -> Result<T, Self> {
        match self.data {
            Some(data) => data.downcast::<T>().map_err(|data| Self {
                to: self.to,
                data: Some(data),
            }),
            None => Err(self),
        }
    }
}

/// A queue of work for the root policy, processed by the channel's work loop.
pub trait WorkQueue: Send + Sync + Debug {
    /// Queues a call into the root policy's work method with `work`.
    ///
    /// This may be called on any thread, including while a subchannel holds
    /// its locks.  Implementations must only queue the work: they must not
    /// block, call a policy, or call into a subchannel.
    fn enqueue(&self, work: Work);
}

/// Used to asynchronously request a call into the LbPolicy's work method if
/// the LbPolicy needs to provide an update without waiting for an update
/// from the channel first.
///
/// A WorkScheduler combines the [`WorkRoute`] of its policy with the channel's
/// [`WorkQueue`].
#[derive(Clone, Debug)]
pub struct WorkScheduler {
    route: WorkRoute,
    queue: Arc<dyn WorkQueue>,
}

impl WorkScheduler {
    /// Creates a WorkScheduler for the root policy.  Only the channel (and
    /// tests) create root schedulers.
    pub(crate) fn new_root(queue: Arc<dyn WorkQueue>) -> Self {
        Self::new(WorkRoute::root(), queue)
    }

    /// Creates a WorkScheduler for the policy at `route`.  Used by the channel
    /// (and its test fakes) to deliver subchannel updates for the route passed
    /// to `new_subchannel`.
    pub(crate) fn new(route: WorkRoute, queue: Arc<dyn WorkQueue>) -> Self {
        Self { route, queue }
    }

    /// Returns a WorkScheduler on the same queue for the child of this
    /// scheduler's policy identified by `id`; see [`WorkRoute::child`].
    pub fn child(&self, id: ChildId) -> Self {
        Self {
            route: self.route.child(id),
            queue: self.queue.clone(),
        }
    }

    /// Returns the route of this scheduler's policy.
    pub fn route(&self) -> &WorkRoute {
        &self.route
    }

    /// Schedules a call into the LbPolicy's work method.  Multiple work calls
    /// carrying a `data` payload of `None` may be coalesced with one another.
    pub fn schedule_work(&self, data: Option<WorkData>) {
        self.queue.enqueue(Work::new(self.route.clone(), data));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_data_downcasts() {
        let mut data = WorkData::new(5u32);
        assert!(data.is::<u32>());
        assert!(!data.is::<i32>());
        assert_eq!(data.downcast_ref::<u32>(), Some(&5));
        assert_eq!(data.downcast_ref::<i32>(), None);
        *data.downcast_mut::<u32>().unwrap() = 6;
        assert_eq!(format!("{data:?}"), "6");

        // A failed downcast returns the data unchanged.
        let data = data.downcast::<i32>().unwrap_err();
        assert_eq!(data.downcast::<u32>().unwrap(), 6);
    }

    #[test]
    fn next_hop_reads_one_level() {
        let root = WorkRoute::root();
        let a = root.child(ChildId(1));
        let b = a.child(ChildId(7));
        let work = Work::new(b.clone(), None);
        assert_eq!(work.next_hop(&root), Some(ChildId(1)));
        assert_eq!(work.next_hop(&a), Some(ChildId(7)));
        assert_eq!(work.next_hop(&b), None);
        // Ids are only unique within a parent: the same id under different
        // parents is a different route.
        assert_ne!(
            root.child(ChildId(1)).child(ChildId(5)),
            root.child(ChildId(2)).child(ChildId(5))
        );
    }

    #[test]
    fn is_within() {
        let root = WorkRoute::root();
        let a = root.child(ChildId(1));
        let work = Work::new(a.child(ChildId(2)), None);
        assert!(work.is_within(&root));
        assert!(work.is_within(&a));
        assert!(!work.is_within(&root.child(ChildId(2))));
        assert!(!Work::new(a.clone(), None).is_within(&a.child(ChildId(2))));
    }

    #[test]
    fn work_downcast_returns_work_unchanged_on_mismatch() {
        let to = WorkRoute::root().child(ChildId(3));
        let work = Work::new(to.clone(), Some(WorkData::new(5u32)));
        let work = work.downcast::<i32>().unwrap_err();
        assert_eq!(work.to(), &to);
        assert_eq!(work.downcast::<u32>().unwrap(), 5);
        assert!(Work::new(to, None).downcast::<u32>().is_err());
    }
}
