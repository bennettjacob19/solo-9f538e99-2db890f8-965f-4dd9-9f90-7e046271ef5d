import os
import tempfile

# 必须在导入 app 之前指定数据目录，避免测试往仓库里写上传文件
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp(prefix="logpager-test-"))
