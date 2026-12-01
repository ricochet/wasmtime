//! Relay a host producer without losing its native item type when a guest
//! forwards the read handle without reading the items itself.
use super::*;
use futures::{StreamExt, channel::mpsc};

type Factory<D> = Box<dyn FnOnce(StoreContextMut<D>) -> Result<HostResourceIndex> + Send>;
type Setup<D> = fn(
    StoreContextMut<D>,
    HostResourceIndex,
    TransmitKind,
) -> Result<(Factory<D>, oneshot::Receiver<()>)>;

pub(super) fn setup<D: 'static, T: Lift + Lower + 'static>() -> Box<dyn Any> {
    Box::new(relay::<D, T> as Setup<D>)
}
pub(crate) fn open<D: 'static>(
    mut store: StoreContextMut<D>,
    idx: HostResourceIndex,
    kind: TransmitKind,
) -> Result<Option<(Factory<D>, oneshot::Receiver<()>)>> {
    let TransmitOrigin::Host { relay, .. } = store.0.transmit_origin(idx)? else {
        return Ok(None);
    };
    let setup = relay()
        .downcast::<Setup<D>>()
        .map_err(|_| format_err!("host producer store type mismatch"))?;
    Ok(Some(setup(store.as_context_mut(), idx, kind)?))
}
pub(crate) fn portable(ty: types::Type) -> bool {
    use types::Type::*;
    match ty {
        Own(_) | Borrow(_) | Stream(_) | Future(_) => false,
        List(l) => portable(l.ty()),
        FixedLengthList(l) => portable(l.ty()),
        Option(o) => portable(o.ty()),
        Tuple(t) => t.types().all(portable),
        Record(r) => r.fields().all(|f| portable(f.ty)),
        Variant(v) => v.cases().all(|c| c.ty.is_none_or(portable)),
        Result(r) => r.ok().is_none_or(portable) && r.err().is_none_or(portable),
        Map(m) => portable(m.key()) && portable(m.value()),
        _ => true,
    }
}
struct End(Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>);
impl Drop for End {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).take();
    }
}
struct Consumer<T> {
    channel: mpsc::Sender<T>,
    _end: End,
}
struct Producer<T> {
    channel: mpsc::Receiver<T>,
    _end: End,
}
fn relay<D: 'static, T: Lower + Lift + 'static>(
    mut store: StoreContextMut<D>,
    idx: HostResourceIndex,
    kind: TransmitKind,
) -> Result<(Factory<D>, oneshot::Receiver<()>)> {
    let (tx, rx) = mpsc::channel(1);
    let (done, wait) = oneshot::channel();
    let end = Arc::new(std::sync::Mutex::new(Some(done)));
    store.as_context_mut().set_consumer(
        idx,
        kind,
        Consumer::<T> {
            channel: tx,
            _end: End(end.clone()),
        },
    )?;
    // Capture the end even if the destination factory is discarded.
    let producer = Producer {
        channel: rx,
        _end: End(end),
    };
    Ok((Box::new(move |dst| dst.new_transmit(kind, producer)), wait))
}
impl<D: 'static, T: Lift + 'static> StreamConsumer<D> for Consumer<T> {
    type Item = T;
    fn poll_consume(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut store: StoreContextMut<D>,
        mut source: Source<T>,
        finish: bool,
    ) -> Poll<Result<StreamResult>> {
        let this = self.get_mut();
        if source.remaining(&mut store)? == 0 {
            return Poll::Ready(Ok(StreamResult::Completed));
        }
        match this.channel.poll_ready(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(_)) => return Poll::Ready(Ok(StreamResult::Dropped)),
            Poll::Pending if finish => return Poll::Ready(Ok(StreamResult::Cancelled)),
            Poll::Pending => return Poll::Pending,
        }
        let mut value = None;
        source.read(store, &mut value)?;
        let value = value.ok_or_else(|| format_err!("missing host payload"))?;
        Poll::Ready(Ok(if this.channel.start_send(value).is_ok() {
            StreamResult::Completed
        } else {
            StreamResult::Dropped
        }))
    }
}
impl<D, T: Lower + 'static> StreamProducer<D> for Producer<T> {
    type Item = T;
    type Buffer = Option<T>;
    fn poll_produce(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        store: StoreContextMut<D>,
        mut dst: Destination<T, Option<T>>,
        finish: bool,
    ) -> Poll<Result<StreamResult>> {
        if dst.remaining(store)? == Some(0) {
            return Poll::Ready(Ok(StreamResult::Completed));
        }
        match self.get_mut().channel.poll_next_unpin(cx) {
            Poll::Ready(Some(value)) => {
                dst.set_buffer(Some(value));
                Poll::Ready(Ok(StreamResult::Completed))
            }
            Poll::Ready(None) => Poll::Ready(Ok(StreamResult::Dropped)),
            Poll::Pending if finish => Poll::Ready(Ok(StreamResult::Cancelled)),
            Poll::Pending => Poll::Pending,
        }
    }
}
