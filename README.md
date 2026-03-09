
# planb

## Overview

![](https://img.shields.io/badge/Python-3.12-blue)
![](https://img.shields.io/badge/License-AGPLv3-blue)

複数候補の中から、最初の処理が指定時間内に終わらなかったとき、完了済みの別候補の結果を取り出す機能を提供します。

```py
import time
from planb import PlanB, Request

def sample_func (sleep_seconds:int, **kwargs) -> "tuple[int, dict[str, typing.Any]]":
  time.sleep(sleep_seconds)
  return sleep_seconds, kwargs

with PlanB() as planb:
  exec_result = planb.exec(
    [
      Request(sample_func, 6, {"a": 1, "b": 2, "c": 3}),
      Request(sample_func, 3, {"a": 1, "b": 2, "c": 3}),
      Request(sample_func, 0, {"a": 1, "b": 2, "c": 3}),
    ],
    giveup_seconds=2
  )
  print(exec_result) #((0, {"a": 1, "b": 2, "c": 3}), True)
print(planb.exceptions()) #{}
```

## Install

```shell
pip install .
```

### Test

```shell
pip install .[test]
pytest .
```

### Document

```py
import planb

help(planb)
```

## Donation

<a href="https://buymeacoffee.com/tikubonn" target="_blank"><img src="doc/img/qr-code.png" width="3000px" height="3000px" style="width:150px;height:auto;"></a>

もし本パッケージがお役立ちになりましたら、少額の寄付で支援することができます。<br>
寄付していただいたお金は書籍の購入費用や日々の支払いに使わせていただきます。
ただし、これは寄付の多寡によって継続的な開発やサポートを保証するものではありません。ご留意ください。

If you found this package useful, you can support it with a small donation.
Donations will be used to cover book purchases and daily expenses.
However, please note that this does not guarantee ongoing development or support based on the amount donated.

## License

© 2026 tikubonn

planb licensed under the [AGPLv3](./LICENSE).
