"""时序数据保留层热存储迁移参考实现。

模块划分:
  segment     不可变时间窗分片与窗口边界
  manifest    窗口权威归属清单(每窗口至多一个属主)
  cluster     新旧两个存储集群的内存仿真
  replicator  后台复制 + 临界区内的有界尾部追赶
  compressor  压缩器(允许 5 分钟延后)
  router      查询路由(按清单属主读, 禁止双端扇出)
  coordinator 三阶段切换协调与回滚
  clock       可注入的确定性时钟
"""

from .clock import SimClock
from .segment import Point, Segment, Window, window_of

__all__ = ["Point", "Segment", "Window", "window_of", "SimClock"]
