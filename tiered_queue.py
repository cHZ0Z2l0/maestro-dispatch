#!/usr/bin/env python3
"""
Tiered Priority Queue for Maestro Dispatch System

Implements a 3-tier queue system with airplane boarding analogy:
- Tier 1 (First Class): Priority 1-99 - Critical tools with recent activity
- Tier 2 (Business Class): Priority 100-999 - High usage tools
- Tier 3 (Economy): Priority 1000-9999 - All other tools

Queue Rules:
- Tools can only move UP in priority (never down)
- No duplicates - each tool appears at most once
- FIFO within each tier
- Workers always consume from front (Tier 1 first)
"""

import threading
from collections import deque
from typing import Optional, Dict, List, Tuple
from datetime import datetime
import time


class QueueItem:
    """Represents a tool in the queue with metadata"""
    
    def __init__(self, tool_name: str, tier: int, enqueued_at: datetime = None):
        self.tool_name = tool_name
        self.tier = tier
        self.enqueued_at = enqueued_at or datetime.now()
    
    def __repr__(self):
        return f"QueueItem({self.tool_name}, T{self.tier}, {self.enqueued_at.strftime('%H:%M:%S')})"


class TieredQueue:
    """
    Thread-safe tiered priority queue for dispatch tools.
    
    Maintains three separate queues (tiers) with strict ordering:
    - Tier 1: Highest priority (processed first)
    - Tier 2: Medium priority
    - Tier 3: Lowest priority
    
    Tools can be promoted between tiers but never demoted.
    """
    
    def __init__(self):
        self.tier1 = deque()  # First Class
        self.tier2 = deque()  # Business Class
        self.tier3 = deque()  # Economy
        
        # Fast lookup: tool_name -> tier
        self.tool_locations = {}  # {tool_name: tier_number}
        
        # Lock for thread safety
        self.lock = threading.RLock()
        
        # Statistics
        self.stats = {
            'total_enqueued': 0,
            'total_dequeued': 0,
            'tier1_upgrades': 0,
            'tier2_upgrades': 0
        }
    
    def add_tier1_tool(self, tool_name: str) -> bool:
        """
        Add tool to Tier 1 (or upgrade from lower tier).
        
        Rules:
        - If already in Tier 1: do nothing (skip)
        - If in Tier 2 or 3: remove and add to END of Tier 1 (upgrade)
        - If not in queue: add to END of Tier 1
        
        Args:
            tool_name: Name of tool to add/upgrade
            
        Returns:
            True if tool was added/upgraded, False if already in Tier 1
        """
        with self.lock:
            current_tier = self.tool_locations.get(tool_name)
            
            if current_tier == 1:
                # Already in Tier 1, skip
                return False
            
            if current_tier == 2:
                # Upgrade from Tier 2
                self._remove_from_tier2(tool_name)
                self.stats['tier1_upgrades'] += 1
            elif current_tier == 3:
                # Upgrade from Tier 3
                self._remove_from_tier3(tool_name)
                self.stats['tier1_upgrades'] += 1
            else:
                # New tool
                self.stats['total_enqueued'] += 1
            
            # Add to end of Tier 1
            item = QueueItem(tool_name, tier=1)
            self.tier1.append(item)
            self.tool_locations[tool_name] = 1
            
            return True
    
    def add_tier2_tool(self, tool_name: str) -> bool:
        """
        Add tool to Tier 2 (only if not already in queue).
        
        Rules:
        - If already in queue (any tier): do nothing (skip)
        - If not in queue: add to END of Tier 2
        
        Args:
            tool_name: Name of tool to add
            
        Returns:
            True if tool was added, False if already in queue
        """
        with self.lock:
            if tool_name in self.tool_locations:
                # Already in queue somewhere, skip
                return False
            
            # Add to end of Tier 2
            item = QueueItem(tool_name, tier=2)
            self.tier2.append(item)
            self.tool_locations[tool_name] = 2
            self.stats['total_enqueued'] += 1
            
            return True
    
    def add_tier3_tool(self, tool_name: str) -> bool:
        """
        Add tool to Tier 3 (only if not already in queue).
        
        Rules:
        - If already in queue (any tier): do nothing (skip)
        - If not in queue: add to END of Tier 3
        
        Args:
            tool_name: Name of tool to add
            
        Returns:
            True if tool was added, False if already in queue
        """
        with self.lock:
            if tool_name in self.tool_locations:
                # Already in queue somewhere, skip
                return False
            
            # Add to end of Tier 3
            item = QueueItem(tool_name, tier=3)
            self.tier3.append(item)
            self.tool_locations[tool_name] = 3
            self.stats['total_enqueued'] += 1
            
            return True
    
    def pop(self) -> Optional[Tuple[str, int, datetime]]:
        """
        Get next tool to process (Tier 1 first, then Tier 2, then Tier 3).
        
        Returns:
            Tuple of (tool_name, tier, enqueued_at) or None if queue empty
        """
        with self.lock:
            item = None
            
            # Try Tier 1 first
            if self.tier1:
                item = self.tier1.popleft()
            # Then Tier 2
            elif self.tier2:
                item = self.tier2.popleft()
            # Finally Tier 3
            elif self.tier3:
                item = self.tier3.popleft()
            
            if item is None:
                return None
            
            # Remove from location tracking
            del self.tool_locations[item.tool_name]
            self.stats['total_dequeued'] += 1
            
            return (item.tool_name, item.tier, item.enqueued_at)
    
    def _remove_from_tier2(self, tool_name: str):
        """Internal: Remove tool from Tier 2 queue (for upgrades)"""
        # Linear search and remove (deque doesn't have fast remove by value)
        # This is OK since Tier 2 is relatively small and upgrades are infrequent
        new_tier2 = deque()
        for item in self.tier2:
            if item.tool_name != tool_name:
                new_tier2.append(item)
        self.tier2 = new_tier2
    
    def _remove_from_tier3(self, tool_name: str):
        """Internal: Remove tool from Tier 3 queue (for upgrades)"""
        new_tier3 = deque()
        for item in self.tier3:
            if item.tool_name != tool_name:
                new_tier3.append(item)
        self.tier3 = new_tier3
    
    def contains(self, tool_name: str) -> bool:
        """Check if tool is in queue (any tier)"""
        with self.lock:
            return tool_name in self.tool_locations
    
    def get_tier(self, tool_name: str) -> Optional[int]:
        """Get which tier a tool is in (1, 2, 3, or None if not in queue)"""
        with self.lock:
            return self.tool_locations.get(tool_name)
    
    def size(self) -> int:
        """Get total number of tools in queue"""
        with self.lock:
            return len(self.tool_locations)
    
    def get_counts(self) -> Dict[str, int]:
        """Get count of tools in each tier"""
        with self.lock:
            return {
                'tier1': len(self.tier1),
                'tier2': len(self.tier2),
                'tier3': len(self.tier3),
                'total': len(self.tool_locations)
            }
    
    def get_stats(self) -> Dict:
        """Get queue statistics"""
        with self.lock:
            counts = self.get_counts()
            
            # Calculate wait times
            now = datetime.now()
            tier1_wait_times = [(now - item.enqueued_at).total_seconds() for item in self.tier1]
            tier2_wait_times = [(now - item.enqueued_at).total_seconds() for item in self.tier2]
            tier3_wait_times = [(now - item.enqueued_at).total_seconds() for item in self.tier3]
            
            return {
                **counts,
                **self.stats,
                'tier1_max_wait_seconds': max(tier1_wait_times) if tier1_wait_times else 0,
                'tier2_max_wait_seconds': max(tier2_wait_times) if tier2_wait_times else 0,
                'tier3_max_wait_seconds': max(tier3_wait_times) if tier3_wait_times else 0,
                'tier1_avg_wait_seconds': sum(tier1_wait_times) / len(tier1_wait_times) if tier1_wait_times else 0,
                'tier2_avg_wait_seconds': sum(tier2_wait_times) / len(tier2_wait_times) if tier2_wait_times else 0,
                'tier3_avg_wait_seconds': sum(tier3_wait_times) / len(tier3_wait_times) if tier3_wait_times else 0
            }
    
    def is_empty(self) -> bool:
        """Check if queue is completely empty"""
        with self.lock:
            return len(self.tool_locations) == 0
    
    def clear(self):
        """Clear entire queue (useful for testing or emergency reset)"""
        with self.lock:
            self.tier1.clear()
            self.tier2.clear()
            self.tier3.clear()
            self.tool_locations.clear()
    
    def peek_next(self) -> Optional[Tuple[str, int]]:
        """
        Peek at next tool without removing it.
        
        Returns:
            Tuple of (tool_name, tier) or None if queue empty
        """
        with self.lock:
            if self.tier1:
                return (self.tier1[0].tool_name, 1)
            elif self.tier2:
                return (self.tier2[0].tool_name, 2)
            elif self.tier3:
                return (self.tier3[0].tool_name, 3)
            return None
    
    def get_tier_snapshot(self, tier: int, max_items: int = 10) -> List[str]:
        """
        Get snapshot of tools in a specific tier (for debugging).
        
        Args:
            tier: Which tier (1, 2, or 3)
            max_items: Maximum number of tools to return
            
        Returns:
            List of tool names (up to max_items)
        """
        with self.lock:
            if tier == 1:
                return [item.tool_name for item in list(self.tier1)[:max_items]]
            elif tier == 2:
                return [item.tool_name for item in list(self.tier2)[:max_items]]
            elif tier == 3:
                return [item.tool_name for item in list(self.tier3)[:max_items]]
            return []


# Example usage and testing
if __name__ == '__main__':
    print("TieredQueue Test")
    print("=" * 60)
    
    queue = TieredQueue()
    
    # Test basic operations
    print("\n1. Adding Tier 3 tools:")
    for tool in ['TOOL_A', 'TOOL_B', 'TOOL_C', 'TOOL_D']:
        queue.add_tier3_tool(tool)
    print(f"   Counts: {queue.get_counts()}")
    print(f"   Tier 3 snapshot: {queue.get_tier_snapshot(3)}")
    
    print("\n2. Adding Tier 2 tools (including TOOL_B which is already in queue):")
    for tool in ['TOOL_B', 'TOOL_E', 'TOOL_F']:
        added = queue.add_tier2_tool(tool)
        print(f"   {tool}: {'added' if added else 'skipped (already in queue)'}")
    print(f"   Counts: {queue.get_counts()}")
    print(f"   Tier 2 snapshot: {queue.get_tier_snapshot(2)}")
    print(f"   Tier 3 snapshot: {queue.get_tier_snapshot(3)}")
    
    print("\n3. Adding Tier 1 tools (upgrading TOOL_A from Tier 3 and TOOL_E from Tier 2):")
    for tool in ['TOOL_A', 'TOOL_E', 'TOOL_G']:
        added = queue.add_tier1_tool(tool)
        print(f"   {tool}: {'added/upgraded' if added else 'skipped (already in Tier 1)'}")
    print(f"   Counts: {queue.get_counts()}")
    print(f"   Tier 1 snapshot: {queue.get_tier_snapshot(1)}")
    print(f"   Tier 2 snapshot: {queue.get_tier_snapshot(2)}")
    print(f"   Tier 3 snapshot: {queue.get_tier_snapshot(3)}")
    
    print("\n4. Popping tools (should get Tier 1 first):")
    for i in range(5):
        result = queue.pop()
        if result:
            tool_name, tier, enqueued_at = result
            print(f"   Popped: {tool_name} (was in Tier {tier})")
        else:
            print(f"   Queue empty")
    print(f"   Counts after popping: {queue.get_counts()}")
    
    print("\n5. Final statistics:")
    stats = queue.get_stats()
    for key, value in stats.items():
        print(f"   {key}: {value}")