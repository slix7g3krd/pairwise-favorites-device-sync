# pairwise-favorites-device-sync

## 领域

应用开发

## 主题

收藏与跨设备同步

## 说明

同步按变更推送、去重按内容标识、列表按服务端对账。

## 目录

- `fullstack/__init__.py`
- `fullstack/favorites.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_favorites.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
