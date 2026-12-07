"""Indexed Job 分片结果核对服务（Shard Gate）。

接收 Pod 上报的分片摘要并暂存；核对时实时读取 Kubernetes Indexed Job
的预期索引与 Pod 状态，输出“齐且一致 / 不齐 / 冲突 / 待核实”结论。
"""

__version__ = "1.0.0"
