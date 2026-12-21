#!/usr/bin/env python3
"""
Network Connectivity Test for Mini HDFS
Run this on BOTH machines to verify network setup
"""
import socket
import sys

def test_connection(host, port, name, timeout=5):
    """Test if a port is reachable"""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect((host, port))
        s.close()
        print(f"✅ {name:30} {host}:{port}")
        return True
    except socket.timeout:
        print(f"❌ {name:30} {host}:{port} - TIMEOUT")
        return False
    except ConnectionRefusedError:
        print(f"❌ {name:30} {host}:{port} - CONNECTION REFUSED (service not running)")
        return False
    except OSError as e:
        if e.errno == 113:  # No route to host
            print(f"❌ {name:30} {host}:{port} - NO ROUTE TO HOST (firewall blocking!)")
        else:
            print(f"❌ {name:30} {host}:{port} - ERROR: {e}")
        return False
    except Exception as e:
        print(f"❌ {name:30} {host}:{port} - ERROR: {e}")
        return False


def main():
    print("="*70)
    print("     Mini HDFS Network Connectivity Test")
    print("="*70)
   
    # Detect which machine we're on
    hostname = socket.gethostname()
    local_ip = socket.gethostbyname(hostname)
    print(f"\nRunning on: {hostname} ({local_ip})")
   
    # Configuration
    NAMENODE_IP = "172.24.140.228"
    DATANODE_IP = "172.24.220.58"
   
    print("\n" + "="*70)
    print("Testing Connections")
    print("="*70)
   
    # Test namenode ports
    print("\n📡 Testing Namenode (172.24.140.228):")
    nn_main = test_connection(NAMENODE_IP, 5000, "Namenode Main Port")
    nn_hb = test_connection(NAMENODE_IP, 5010, "Namenode Heartbeat Port")
   
    # Test datanode ports
    print("\n📡 Testing Datanodes (172.24.220.58):")
    dn1 = test_connection(DATANODE_IP, 5001, "Datanode1 Port")
    dn2 = test_connection(DATANODE_IP, 5002, "Datanode2 Port")
   
    # Summary
    print("\n" + "="*70)
    print("Summary")
    print("="*70)
   
    all_ok = nn_main and nn_hb and dn1 and dn2
   
    if all_ok:
        print("✅ All ports are reachable! Network setup is correct.")
        print("\nYou can now start the HDFS services.")
    else:
        print("❌ Some ports are not reachable.")
        print("\n🔧 Troubleshooting steps:")
       
        if not nn_main or not nn_hb:
            print("\n  Namenode issues:")
            print("  1. On Machine 1 (172.24.140.228):")
            print("     - Check if namenode is running: ps aux | grep namenode")
            print("     - Check if ports are listening: netstat -tuln | grep -E '5000|5010'")
            print("     - Open firewall: sudo ufw allow 5000/tcp && sudo ufw allow 5010/tcp")
       
        if not dn1 or not dn2:
            print("\n  Datanode issues:")
            print("  2. On Machine 2 (172.24.220.58):")
            print("     - Check if datanodes are running: ps aux | grep datanode")
            print("     - Check if ports are listening: netstat -tuln | grep -E '5001|5002'")
            print("     - Open firewall: sudo ufw allow 5001/tcp && sudo ufw allow 5002/tcp")
       
        print("\n  General network issues:")
        print("  3. Test basic connectivity:")
        print(f"     - From this machine, ping the other: ping {NAMENODE_IP if local_ip != NAMENODE_IP else DATANODE_IP}")
        print("     - Check firewall status: sudo ufw status")
        print("     - Temporarily disable firewall (testing only): sudo ufw disable")
   
    print("="*70)


if __name__ == "__main__":
    main()
