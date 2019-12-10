# What about the Clock?
## Discrete Event-Driven Simulation
The idea of building an event-driven framework, in addition to the desire to run in both simulation and realtime
The initial design envisioned relying on simpy as a core simulation and realtime clock provider.
Problems rose with simpy (and any similar discrete-event simulator)

## Realtime Event-Driven

### The problem with simpy
Current implementation of RealtimeEnvironment.step() sleeps for delta = real_time - time() to sync with python's monotonic clock.
The issue with this implementation is in the case where the simpy interacts with the outside world, and events are scheduled in RealtimeEnvironment as consequence of these interactions.
More specifically is when  RealtimeEnvironment.run() for long enough, and a separate Process/Thread listens for some system activity (network packets) based on which events with be queue in simpy. The following code is an example:
```python
import simpy
from concurrent.futures import ThreadPoolExecutor as Executor
executor = Executor(max_workers=1)

env = simpy.rt.RealtimeEnvironment(strict=True)

def event1(env):
    yield env.timeout(1)
    print("event1")

def event2(env):
    yield env.timeout(2)
    print("event2")

def event3(env):
    yield env.timeout(3)
    print("event3")

env.process(event1(env))
executor.submit(env.run, 5)
env.process(event2(env))
env.process(event3(env))
```
The output would be:
```
event1
```
event2 and event3 will never be executed since the moment BaseEnvironment's until event is hit and simpy goes for a 5s sleep, there is no way to avoid calling StopSimulation.callback
One way to fix this, is somehow interrupt the realtime sleep loop whenever we are no longer sleeping for the head of the events queue. This could be achieved for example by continuously checking if the current event for which we are sleeping in the while loop, is still at the head of the queue, while also sleeping for as briefly as possible with ```sleep()```. This will lead, though, to a close to a busy loop situation (using sleep(1e-6)) and will produce too much cpu load.
A better way could be to use threading.Event clear/wait/set to implement interruptible sleep.

- Another issue is that of the thread-safety/non-safety of simpy's internals. When calling schedule, increased eid counter and peeking, especially since heapq isn't thread-safe.
With that said, the snippet bellow shows how to replace heapq with Python's thread-safe PriorityQueue.

```python
from queue import PriorityQueue as Queue, Empty
...
def __init__(self, initial_time=0):
...
    self._queue = Queue()  # The list of all currently scheduled events.
...

def now(self):
    """The current simulation time."""
    with self._queue.mutex:
        now = self._now
    return now
    
def schedule(self, event, priority=NORMAL, delay=0):
    """Schedule an *event* with a given *priority* and a *delay*."""
    with self._queue.mutex:
        eid = next(self._eid)
    self._queue.put((self._now + delay, priority, eid, event))

def peek(self):
    with self._queue.mutex:
        try:
            return self._queue.queue[0][0]
        except IndexError:
            return Infinity

     def step(self):
        """Process the next event.
        """
        try:
            self._now, _, _, event = self._queue.get(block=False)
        except (IndexError, Empty):
            raise EmptySchedule()
        # Process callbacks of the event. Set the events callbacks to None
        # immediately to prevent concurrent modifications.
        callbacks, event.callbacks = event.callbacks, None

```

Yet, still, these issues and their fixes would force the maintenance of custom patched simpy version, a not so desirable situation.

Another alternative, that is still hacky but still would rely on the official simpy code base, using the simulated time ```Environment``` and handling realtime sleep and wakeup outside of simpy as shown in the snippet bellow.

```python
import simpy, queue, threading, time

Infinity = float('inf')

def event1(env):
    yield env.timeout(1)
    print("event1")

def event2(env):
    yield env.timeout(2)
    print("event2")

def event3(env):
    yield env.timeout(3)
    print("event3")


def simthread(tasks):
    env = simpy.Environment(time.time())

    while True:
        delay = env.peek() - time.time()
        if delay <= 0:
            env.step()
            continue

        try:
            func = tasks.get(timeout=None if delay == Infinity else delay)
        except queue.Empty:
            continue

        # Use an falsey function object as exit code.
        if not func:
            return
        func(env)

tasks = queue.Queue()
thread = threading.Thread(target=simthread, args=(tasks,))
thread.start()
tasks.put(lambda env: env.process(event1(env)))
tasks.put(lambda env: env.process(event2(env)))
tasks.put(lambda env: env.process(event3(env)))
time.sleep(3)
# Signal simulation thread to exit.
tasks.put(None)
thread.join()
```

And to conclude, the final issue is the queue explosion effect, when the simulation produces so many events and timeouts that the ```tasks``` queue will keep growing forever, since even after canceling and events it will still stay in the Queue.

The ultimate solution is to move away from simpy.

### asyncio
Oh asyncio! it took sometime but here we are. Asyncio proved to be an ideal alternative to memory-effeciently implement our event-driven ```node``` 
# What about RPC?

## RPyC objects latency

# What about Node's communication?
## TCP
## UDP