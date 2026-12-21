# ~/MiniHDFS/common/config.py 
# Common configuration for Mini HDFS - PRODUCTION OPTIMIZED 
# Namenode Configuration 
NAMENODE_HOST = "172.24.140.228"   # Namenode IP 
NAMENODE_PORT = 5000 
# Heartbeat Configuration 
HEARTBEAT_PORT = 5010 
HEARTBEAT_INTERVAL = 5 
HEARTBEAT_TIMEOUT = 15 
# Datanode Configuration (using provided ZeroTier IPs) 
DATANODES = { 
"datanode1": ("172.24.220.58", 5001),  # DataNode 1 IP and port 
"datanode2": ("172.24.220.58", 5002)  # DataNode 2 IP and port 
} 
# Client Configuration 
CLIENT_NAMENODE_HOST = NAMENODE_HOST 
CLIENT_NAMENODE_PORT = NAMENODE_PORT 
# Dashboard Configuration 
DASHBOARD_HOST = "0.0.0.0" 
DASHBOARD_PORT = 8000 
# HDFS Parameters 
CHUNK_SIZE = 2 * 1024 * 1024  # 2MB chunks 
REPLICATION_FACTOR = 2 
RECV_BUFFER_SIZE = 1048576    # 1MB buffer 
SEND_BUFFER_SIZE = 1048576    # 1MB buffer 
# TCP Socket Tuning 
SO_RCVBUF_SIZE = 2 * 1024 * 1024  # 2MB TCP receive buffer 
SO_SNDBUF_SIZE = 2 * 1024 * 1024  # 2MB TCP send buffer 
TCP_NODELAY = True 
SO_KEEPALIVE = True 
# Performance Tuning 
MAX_RETRIES = 3 
RETRY_DELAY = 2 
SEND_THROTTLE_SLEEP = 0.0001  # Minimal throttle for header separation 
# Progress Reporting Interval 
PROGRESS_UPDATE_BYTES = 1024 * 1024  # Report every 1MB
