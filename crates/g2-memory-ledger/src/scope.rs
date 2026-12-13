use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A stable, predeclared owner label stored on live allocations.
///
/// Keep the ID-to-name mapping with the measurement harness. IDs are numeric
/// so allocator hooks never need to allocate or format a label.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Owner {
    kind: OwnerKind,
    id: u32,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum OwnerKind {
    Runtime,
    Dependency,
}

impl Owner {
    /// The conservative owner used when no explicit scope is active.
    pub const UNKNOWN_DEPENDENCY: Self = Self {
        kind: OwnerKind::Dependency,
        id: 0,
    };

    /// Construct a Rockstream-owned allocation label.
    pub const fn runtime(id: u32) -> Self {
        Self {
            kind: OwnerKind::Runtime,
            id,
        }
    }

    /// Construct a dependency-owned allocation label.
    pub const fn dependency(id: u32) -> Self {
        Self {
            kind: OwnerKind::Dependency,
            id,
        }
    }

    pub(crate) const fn is_dependency(self) -> bool {
        matches!(self.kind, OwnerKind::Dependency)
    }

    pub(crate) const fn kind_tag(self) -> u64 {
        match self.kind {
            OwnerKind::Runtime => 0,
            OwnerKind::Dependency => 1,
        }
    }

    pub(crate) const fn encode(self) -> u64 {
        ((self.id as u64) << 1) | self.kind_tag()
    }

    pub(crate) const fn from_parts(kind: u64, id: u32) -> Self {
        Self {
            kind: if kind == 0 {
                OwnerKind::Runtime
            } else {
                OwnerKind::Dependency
            },
            id,
        }
    }

    pub(crate) const fn decode(bits: u64) -> Self {
        Self::from_parts(bits & 1, (bits >> 1) as u32)
    }
}

impl Default for Owner {
    fn default() -> Self {
        Self::UNKNOWN_DEPENDENCY
    }
}

/// The tracked expected lifetime of a live backing allocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Lifetime {
    /// No explicit lifetime classification was active at allocation time.
    Unspecified = 0,
    /// Scratch or other bounded work expected to end with the operation.
    Temporary = 1,
    /// State or another allocation expected to survive the current operation.
    Retained = 2,
}

impl Lifetime {
    pub(crate) const fn from_tag(tag: u64) -> Self {
        match tag {
            1 => Self::Temporary,
            2 => Self::Retained,
            _ => Self::Unspecified,
        }
    }
}

/// Allocation attribution applied to allocations made in a synchronous scope.
///
/// Scopes are caller-supplied labels; the ledger does not inspect call stacks
/// or infer which crate made an allocation. Enter a dependency scope at the
/// dependency call boundary when its allocations should be attributed
/// separately. Nested scopes replace the current label for their duration and
/// restore the outer label on return. A spawned task does not inherit the
/// spawning thread's scope; wrap its body in `with_scope` or its future in
/// [`OwnerFuture`] on every task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Scope {
    owner: Owner,
    lifetime: Lifetime,
    shared: bool,
}

impl Scope {
    /// Create an explicit owner/lifetime scope.
    pub const fn new(owner: Owner, lifetime: Lifetime, shared: bool) -> Self {
        Self {
            owner,
            lifetime,
            shared,
        }
    }

    /// The conservative attribution for allocations outside an explicit scope.
    pub const fn unknown_dependency() -> Self {
        Self::new(Owner::UNKNOWN_DEPENDENCY, Lifetime::Unspecified, false)
    }

    /// Owner label captured on each allocation made in this scope.
    pub const fn owner(self) -> Owner {
        self.owner
    }

    /// Lifetime class captured on each allocation made in this scope.
    pub const fn lifetime(self) -> Lifetime {
        self.lifetime
    }

    /// Whether this one backing allocation is marked as shared.
    pub const fn is_shared(self) -> bool {
        self.shared
    }

    /// Return this scope with its backing allocation marked shared.
    pub const fn with_shared(self) -> Self {
        Self {
            shared: true,
            ..self
        }
    }

    pub(crate) const fn encode(self) -> u64 {
        (self.owner.encode() << 3) | ((self.lifetime as u64) << 1) | (self.shared as u64)
    }

    pub(crate) const fn decode(bits: u64) -> Self {
        Self {
            owner: Owner::decode(bits >> 3),
            lifetime: Lifetime::from_tag((bits >> 1) & 3),
            shared: bits & 1 == 1,
        }
    }
}

thread_local! {
    static ACTIVE_SCOPE: Cell<Scope> = const { Cell::new(Scope::unknown_dependency()) };
}

/// Return the scope active on the current thread.
pub fn current_scope() -> Scope {
    ACTIVE_SCOPE.with(Cell::get)
}

/// Run a synchronous closure under an attribution scope, restoring its caller's
/// scope even if the closure unwinds.
///
/// Do not return a future from this closure expecting the scope to cover its
/// polls: the scope is restored as soon as this synchronous call returns. Use
/// [`OwnerFuture`] for async work.
pub fn with_scope<R>(scope: Scope, f: impl FnOnce() -> R) -> R {
    let _guard = ScopeGuard::enter(scope);
    f()
}

struct ScopeGuard {
    previous: Scope,
}

impl ScopeGuard {
    fn enter(scope: Scope) -> Self {
        let previous = ACTIVE_SCOPE.with(|active| active.replace(scope));
        Self { previous }
    }
}

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        ACTIVE_SCOPE.with(|active| active.set(self.previous));
    }
}

/// A future whose attribution scope is installed separately on every poll.
///
/// This handles executor task migration: TLS is thread-local, so holding a
/// normal scope guard across `.await` can attribute work to the wrong task or
/// thread. Each `poll` runs under the requested scope, and dropping the inner
/// future also runs under it. The inner future is dropped as soon as it returns
/// `Ready`; polling the wrapper again after completion panics, matching the
/// Future contract. Scopes are not inherited by detached or spawned work; wrap
/// each spawned future separately. `new` accepts an already-constructed
/// future, so allocations made while constructing that value retain the scope
/// active at the call site. Use [`OwnerFuture::from_factory`] to construct it
/// under the requested scope.
pub struct OwnerFuture<F: Future> {
    inner: Option<Pin<Box<F>>>,
    scope: Scope,
}

impl<F: Future> OwnerFuture<F> {
    /// Wrap an already-constructed future.
    ///
    /// The future value is constructed before this call, under the caller's
    /// current scope. Its heap storage, every poll, and its drop run under
    /// `scope`; allocations performed while constructing `future` do not.
    pub fn new(scope: Scope, future: F) -> Self {
        let inner = with_scope(scope, || Box::pin(future));
        Self {
            inner: Some(inner),
            scope,
        }
    }

    /// Construct and wrap a future while `scope` is active.
    ///
    /// This attributes allocations made by the factory, the future's heap
    /// storage, every poll, and its drop to the requested scope.
    pub fn from_factory(scope: Scope, factory: impl FnOnce() -> F) -> Self {
        let inner = with_scope(scope, || Box::pin(factory()));
        Self {
            inner: Some(inner),
            scope,
        }
    }
}

impl<F: Future> Future for OwnerFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = ScopeGuard::enter(this.scope);
        let result = match this.inner.as_mut() {
            Some(inner) => inner.as_mut().poll(cx),
            None => panic!("OwnerFuture polled after completion"),
        };
        if result.is_ready() {
            drop(this.inner.take());
        }
        result
    }
}

impl<F: Future> Drop for OwnerFuture<F> {
    fn drop(&mut self) {
        let _guard = ScopeGuard::enter(self.scope);
        drop(self.inner.take());
    }
}
