"""
Load Balancer for Dispatch Servers
Manages round-robin distribution across multiple dispatch servers and ports.

Simulates dispatch-server-prod behavior with 3 servers × 4 dispatchers = 12 total dispatchers.
Maestro uses max 10 concurrent workers, leaving 2 dispatchers reserved for force-fresh requests.
"""

import threading
from typing import Tuple, List
import time


class DispatchLoadBalancer:
    """
    Round-robin load balancer for dispatch servers.
    
    Distributes requests across multiple servers and ports in a fair manner.
    Thread-safe for concurrent worker processes.
    """
    
    def __init__(self, servers: List[str], ports: List[str]):
        """
        Initialize the load balancer.
        
        Args:
            servers: List of dispatch server hostnames
            ports: List of port numbers (as strings)
        """
        self.servers = servers
        self.ports = ports
        
        # Create list of all dispatcher endpoints (server, port combinations)
        # Iterate ports first, then servers to distribute load across servers evenly
        # Order: server1-port1, server2-port1, server3-port1, server1-port2, server2-port2, ...
        self.dispatchers = []
        for port in ports:
            for server in servers:
                self.dispatchers.append((server, port))
        
        # Round-robin counter
        self._counter = 0
        self._lock = threading.Lock()
        
        # Track dispatcher usage for monitoring
        self._usage_stats = {}
        for dispatcher in self.dispatchers:
            self._usage_stats[dispatcher] = {
                'requests': 0,
                'last_used': None
            }
    
    def get_next_dispatcher(self) -> Tuple[str, str]:
        """
        Get the next dispatcher using round-robin algorithm.
        
        Returns:
            Tuple of (server_hostname, port_string)
        """
        with self._lock:
            # Get current dispatcher
            dispatcher = self.dispatchers[self._counter]
            
            # Update usage stats
            self._usage_stats[dispatcher]['requests'] += 1
            self._usage_stats[dispatcher]['last_used'] = time.time()
            
            # Increment counter (wrap around)
            self._counter = (self._counter + 1) % len(self.dispatchers)
            
            return dispatcher
    
    def get_usage_stats(self) -> dict:
        """
        Get usage statistics for all dispatchers.
        
        Returns:
            Dictionary with usage stats for monitoring
        """
        with self._lock:
            return {
                'total_dispatchers': len(self.dispatchers),
                'servers': self.servers,
                'ports': self.ports,
                'current_position': self._counter,
                'dispatcher_stats': self._usage_stats.copy()
            }
    
    def get_least_used_dispatcher(self) -> Tuple[str, str]:
        """
        Get the dispatcher with the least requests (for force-fresh fallback).
        
        Returns:
            Tuple of (server_hostname, port_string)
        """
        with self._lock:
            # Find dispatcher with minimum requests
            min_dispatcher = min(
                self._usage_stats.items(),
                key=lambda x: x[1]['requests']
            )
            return min_dispatcher[0]
    
    def reset_stats(self):
        """Reset usage statistics (useful for testing or periodic resets)"""
        with self._lock:
            for dispatcher in self._usage_stats:
                self._usage_stats[dispatcher]['requests'] = 0
                self._usage_stats[dispatcher]['last_used'] = None
            self._counter = 0


def create_load_balancer_from_config(config: dict) -> DispatchLoadBalancer:
    """
    Factory function to create load balancer from configuration.
    
    Args:
        config: Maestro configuration dictionary
        
    Returns:
        Configured DispatchLoadBalancer instance
    """
    servers = config['maestro']['dispatch_servers']
    ports = config['maestro']['dispatch_ports']
    
    return DispatchLoadBalancer(servers, ports)


# Example usage and testing
if __name__ == '__main__':
    # Simulate the configuration
    test_servers = [
        "dispatch-server-01.your-company.com",
        "dispatch-server-02.your-company.com",
        "dispatch-server-03.your-company.com"
    ]
    test_ports = ["20061", "20062", "20063", "20064"]
    
    lb = DispatchLoadBalancer(test_servers, test_ports)
    
    print("Dispatch Load Balancer Test")
    print("=" * 60)
    print(f"Total Dispatchers: {len(lb.dispatchers)}")
    print(f"Servers: {len(test_servers)}")
    print(f"Ports per server: {len(test_ports)}")
    print()
    
    # Simulate 24 requests (2 full rounds)
    print("Simulating 24 requests (2 full round-robin cycles):")
    print("-" * 60)
    for i in range(24):
        server, port = lb.get_next_dispatcher()
        print(f"Request {i+1:2d}: {server:40s} Port {port}")
    
    print()
    print("Usage Statistics:")
    print("-" * 60)
    stats = lb.get_usage_stats()
    for dispatcher, info in stats['dispatcher_stats'].items():
        server, port = dispatcher
        print(f"{server:40s} Port {port}: {info['requests']} requests")
