from collections.abc import Callable
from typing import Self

from python_library.category.category_component import ICategoryComponent


class CategoryAction[**P, R](ICategoryComponent):
    def __init__(self, action: Callable[P, R]) -> None:
        super().__init__()
        self.action: Callable[P, R] = action

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.action(*args, **kwargs)

    def invoke(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.action(*args, **kwargs)

    def get(self, name: str) -> ICategoryComponent:
        raise KeyError(f"CategoryAction has no children: cannot get '{name}'")

    def get_all_actions(self) -> list[Self]:
        return [self]
