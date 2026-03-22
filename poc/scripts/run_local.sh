#!/usr/bin/env bash
# run_local.sh — chạy toàn bộ PoC không cần Docker
# Yêu cầu: Python 3.10–3.13 (pydantic-core chưa hỗ trợ 3.14+)
# Cách dùng: bash poc/scripts/run_local.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
POC_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# ---------- màu sắc ----------
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERR]${NC}   $*"; }

# ---------- 0. Tìm Python 3.10–3.13 ----------
# pydantic-core 2.9.x dùng PyO3 0.22, chỉ hỗ trợ Python ≤ 3.13
find_python() {
    for ver in 3.13 3.12 3.11 3.10; do
        if command -v "python${ver}" &>/dev/null; then
            PYTHON_BIN="python${ver}"
            info "Dùng $PYTHON_BIN ($(python${ver} --version 2>&1))"
            return 0
        fi
    done
    # Fallback: kiểm tra python3 mặc định có phải ≤ 3.13 không
    local ver
    ver=$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || echo "0.0")
    local major minor
    major=$(echo "$ver" | cut -d. -f1)
    minor=$(echo "$ver" | cut -d. -f2)
    if [[ "$major" -eq 3 && "$minor" -le 13 ]]; then
        PYTHON_BIN="python3"
        info "Dùng python3 ($ver)"
        return 0
    fi
    error "Không tìm thấy Python 3.10–3.13. Máy đang dùng Python $ver."
    error "pydantic-core 2.9.x chưa hỗ trợ Python 3.14+."
    error "Cách khắc phục:"
    error "  macOS : brew install python@3.13"
    error "  Ubuntu: sudo apt install python3.13"
    error "Sau đó chạy lại: bash poc/scripts/run_local.sh"
    exit 1
}

# ---------- 1. Cài / khởi động RabbitMQ ----------
start_rabbitmq() {
    info "Kiểm tra RabbitMQ..."
    if command -v rabbitmq-server &>/dev/null; then
        info "RabbitMQ đã có. Đang khởi động..."
        if [[ "$OSTYPE" == "darwin"* ]]; then
            brew services start rabbitmq 2>/dev/null || true
        else
            sudo systemctl start rabbitmq-server 2>/dev/null || sudo service rabbitmq-server start 2>/dev/null || true
        fi
    else
        warn "RabbitMQ chưa cài. Đang cài..."
        if [[ "$OSTYPE" == "darwin"* ]]; then
            brew install rabbitmq
            brew services start rabbitmq
        elif command -v apt-get &>/dev/null; then
            sudo apt-get update -qq
            sudo apt-get install -y rabbitmq-server
            sudo systemctl enable --now rabbitmq-server
        else
            error "Không thể tự cài RabbitMQ. Hãy cài thủ công rồi chạy lại script."
            exit 1
        fi
    fi

    # Chờ RabbitMQ sẵn sàng (tối đa 30s)
    info "Chờ RabbitMQ lắng nghe port 5672..."
    for i in $(seq 1 30); do
        if "${PYTHON_BIN:-python3}" -c "import socket; s=socket.socket(); s.settimeout(1); s.connect(('localhost',5672)); s.close()" 2>/dev/null; then
            info "RabbitMQ sẵn sàng."
            return 0
        fi
        sleep 1
    done
    error "RabbitMQ không khởi động được sau 30s."
    exit 1
}

# ---------- 2. Tạo virtual environment dùng chung ----------
setup_venv() {
    VENV_DIR="$POC_DIR/.venv"
    # Nếu venv cũ được tạo bằng python3.14 → xóa và tạo lại
    if [[ -d "$VENV_DIR" ]]; then
        local venv_ver
        venv_ver=$("$VENV_DIR/bin/python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || echo "0.0")
        local venv_minor
        venv_minor=$(echo "$venv_ver" | cut -d. -f2)
        if [[ "$venv_minor" -ge 14 ]]; then
            warn "venv cũ dùng Python $venv_ver (không tương thích). Tạo lại với $PYTHON_BIN..."
            rm -rf "$VENV_DIR"
        fi
    fi
    if [[ ! -d "$VENV_DIR" ]]; then
        info "Tạo virtual environment tại $VENV_DIR ($PYTHON_BIN)..."
        "$PYTHON_BIN" -m venv "$VENV_DIR"
    fi
    source "$VENV_DIR/bin/activate"

    info "Cài dependencies cho tất cả services..."
    for svc in order-service inventory-service payment-service notification-service analytics-service; do
        REQ="$POC_DIR/$svc/requirements.txt"
        if [[ -f "$REQ" ]]; then
            pip install -q -r "$REQ"
        fi
    done

    # Thêm httpx cho load_test / experiment_report nếu chưa có
    pip install -q httpx 2>/dev/null || true
}

# ---------- 3. Biến môi trường mặc định ----------
export RABBITMQ_HOST=localhost
export DB_PATH=/tmp/orders.db
export PAYMENT_FAILURE_RATE=0.35
export PAYMENT_MAX_RETRIES=3
export PAYMENT_RETRY_DELAY_MS=5000
export PAYMENT_DB_PATH=/tmp/payments.db
export ANALYTICS_DELAY_SECONDS=2.0

PIDS=()

# ---------- 4. Hàm khởi động từng service ----------
start_service() {
    local name="$1"
    local svc_dir="$POC_DIR/$name"
    local logfile="/tmp/${name}.log"
    local extra_args="${2:-}"

    info "Khởi động $name  →  log: $logfile"
    if [[ "$name" == "order-service" ]]; then
        (cd "$svc_dir" && python -m uvicorn app:app --host 0.0.0.0 --port 8000 --log-level info) \
            >"$logfile" 2>&1 &
    else
        (cd "$svc_dir" && python app.py $extra_args) >"$logfile" 2>&1 &
    fi
    PIDS+=($!)
}

# ---------- 5. Dọn dẹp khi Ctrl+C ----------
cleanup() {
    echo ""
    warn "Đang dừng tất cả services..."
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    info "Đã dừng."
    exit 0
}
trap cleanup INT TERM

# ============ MAIN ============
find_python
start_rabbitmq
setup_venv

start_service "order-service"
start_service "inventory-service"
start_service "payment-service"
start_service "notification-service"
start_service "analytics-service"

info "======================================================="
info "  Tất cả services đang chạy!"
info "  Order API  : http://localhost:8000"
info "  Health     : http://localhost:8000/health"
info "  RabbitMQ UI: http://localhost:15672  (guest/guest)"
info "  Log files  : /tmp/<service-name>.log"
info "  Nhấn Ctrl+C để dừng tất cả."
info "======================================================="

# Giữ script chạy, hiện log realtime của order-service
tail -f /tmp/order-service.log &
PIDS+=($!)
wait
