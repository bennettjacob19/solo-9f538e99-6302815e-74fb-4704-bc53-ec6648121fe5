FROM python:3.11-slim

# 时序演练台：Flask 后端 + 页面，以及由引擎拉起的本地子进程演练脚本。
WORKDIR /app

# 先装依赖（利用层缓存）
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check -r /app/requirements.txt

# 拷贝项目代码
COPY . /app

# 演练子进程需要可执行权限（也通过 python 显式调用，这里仅为规范）
RUN chmod +x /app/sim/containers/*.py /app/scripts/*.py 2>/dev/null || true

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT=8000 \
    HOST=0.0.0.0

EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=4s --start-period=3s --retries=6 \
  CMD python -c "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8000/api/health',timeout=3); sys.exit(0 if r.status==200 else 1)"

# 直接运行 Flask 应用；容器内由同一 Python 解释器拉起三组角色子进程。
CMD ["python", "app/server.py"]
