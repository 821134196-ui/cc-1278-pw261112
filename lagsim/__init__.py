"""虚拟链路聚合协议模拟器(lagsim)。

两路链路聚合载送同一条字节流;旧端使用有限宽度序号,重启后重选
起始序号;下游在接收缓存上限内区分前次连接残留、合法乱序与当前重发,
并对比"直接丢弃积压路径"与"保留分代重组"两种策略的开销。
"""

from .scenarios import SCENARIOS, Config, run_scenario
from .sim import Sim

__all__ = ["SCENARIOS", "Config", "run_scenario", "Sim"]
