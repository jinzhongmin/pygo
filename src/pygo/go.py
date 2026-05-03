import functools
import queue
import threading
import sys
from typing import Generic, List, Optional, TypeVar, Callable, Any

T = TypeVar("T")


class chan(queue.Queue, Generic[T]):
    def __init__(self, element_type: type[T], maxsize: int = 0):
        """
        :param element_type: 通道中元素的类型
        :param maxsize: 队列最大容量，0 表示无界（默认）
        """
        super().__init__(maxsize)
        self._type = element_type

    def send(self, item: T, block=True, timeout: Optional[float] = None) -> None:
        """发送元素，若类型不匹配则抛出 TypeError"""
        if not isinstance(item, self._type):
            raise TypeError(
                f"expected {self._type.__name__}, got {type(item).__name__}"
            )
        self.put(item, block=block, timeout=timeout)  # 继承自 queue.Queue

    def recv(self, block=True, timeout: Optional[float] = None) -> Optional[T]:
        try:
            return self.get(block=block, timeout=timeout)
        except queue.Empty:
            return None


def go(func: Callable[..., Any], *args, **kwargs) -> threading.Thread:
    """
    启动一个新线程执行 func(*args, **kwargs)，异常自动打印到 stderr。
    返回线程对象，以便后续 join（可选）。
    """

    def target():
        try:
            func(*args, **kwargs)
        except Exception as e:
            # 避免异常静默丢失，打印到标准错误（可改为 logging）

            print(
                f"Unhandled exception in goroutine {func.__name__}: {e}",
                file=sys.stderr,
            )

    t = threading.Thread(target=target)
    t.start()
    return t


def withGo(func: Callable[..., Any]) -> Callable[..., threading.Thread]:
    """装饰器，使函数在调用时自动在新线程中执行（复用 Go 的实现）"""

    @functools.wraps(func)
    def wrapper(*args, **kwargs) -> threading.Thread:
        return go(func, *args, **kwargs)  # 直接使用 Go 启动线程

    return wrapper


class waitGroup:
    """线程安全的等待组，类似于 Go 的 sync.WaitGroup"""

    def __init__(self):
        self._count = 0
        self._cond = threading.Condition()

    def add(self, delta: int = 1):
        """增加或减少等待计数器（delta 可为负数）。delta=0 时无效果。"""
        if delta == 0:
            return
        with self._cond:
            new_count = self._count + delta
            if new_count < 0:
                raise RuntimeError("WaitGroup 计数器不能为负数")
            self._count = new_count
            if self._count == 0:
                self._cond.notify_all()

    def done(self):
        """相当于 add(-1)，标记一个任务完成"""
        self.add(-1)

    def wait(self):
        """阻塞直到计数器变为 0"""
        with self._cond:
            while self._count > 0:
                self._cond.wait()


class Case(Generic[T]):
    def __init__(self, ch: chan[T], fn: Callable[[T], None]) -> None:
        self._ch = ch
        self._fn = fn

    def exec(self):
        rcv = self._ch.recv(False)
        if rcv is None:
            return False
        self._fn(rcv)
        return True


def Select(cases: List[Case], default: Optional[Callable[[], None]] = None):
    for i, case in enumerate(cases):
        if case.exec():
            # cases.append(cases.pop(i))
            return
    if default:
        default()
