#!/usr/bin/env python3
"""
Queue Monitoring and Statistics for Maestro

Provides monitoring, logging, and alerting for the TieredQueue.
Tracks queue health, wait times, and potential issues.
"""

import time
from datetime import datetime
from typing import Dict
import python_utility


class QueueMonitor:
    """
    Monitors queue health and logs statistics.
    
    Can send alerts when:
    - Tier 2/3 wait times exceed thresholds
    - Queue size grows too large
    - Processing rate falls below expected
    """
    
    def __init__(self, config: dict, tiered_queue):
        """
        Initialize queue monitor.
        
        Args:
            config: Maestro configuration dictionary
            tiered_queue: TieredQueue instance to monitor
        """
        self.config = config
        self.queue = tiered_queue
        
        # Get monitoring config
        monitor_config = config.get('queue_monitoring', {})
        self.enabled = monitor_config.get('enabled', True)
        self.log_interval_seconds = monitor_config.get('log_interval_seconds', 300)  # 5 min default
        self.alert_tier2_wait_minutes = monitor_config.get('alert_tier2_wait_minutes', 30)
        self.alert_tier3_wait_minutes = monitor_config.get('alert_tier3_wait_minutes', 60)
        
        # Tracking
        self.last_log_time = None
        self.last_alert_time = {}  # {alert_type: timestamp}
        self.alert_cooldown_seconds = 1800  # 30 min between same alert type
        
        # Historical stats
        self.history = {
            'queue_sizes': [],
            'processing_rates': [],
            'max_wait_times': []
        }
        
        self.logfile = 'queue_monitor.log'
        self.logPrefix = '[Q_MON] '
    
    def log(self, message):
        """Log message with queue monitor prefix"""
        python_utility.log_message(self.logPrefix + message, self.logfile, buffered=False)
    
    def should_log_stats(self) -> bool:
        """Check if it's time to log statistics"""
        if not self.enabled:
            return False
        
        if self.last_log_time is None:
            return True
        
        elapsed = (datetime.now() - self.last_log_time).total_seconds()
        return elapsed >= self.log_interval_seconds
    
    def log_stats(self):
        """Log current queue statistics"""
        if not self.enabled:
            return
        
        try:
            stats = self.queue.get_stats()
            counts = self.queue.get_counts()
            
            self.log("-" * 80)
            self.log("QUEUE STATISTICS")
            self.log("-" * 80)
            self.log(f"Timestamp: {datetime.now().strftime('%d-%b-%Y %H:%M:%S')}")
            self.log("")
            
            self.log("Queue Counts:")
            self.log(f"  Tier 1 (First Class):  {counts['tier1']:3d} tools")
            self.log(f"  Tier 2 (Business):     {counts['tier2']:3d} tools")
            self.log(f"  Tier 3 (Economy):      {counts['tier3']:3d} tools")
            self.log(f"  Total in queue:        {counts['total']:3d} tools")
            self.log("")
            
            self.log("Wait Times (max):")
            self.log(f"  Tier 1: {stats['tier1_max_wait_seconds']/60:6.1f} minutes")
            self.log(f"  Tier 2: {stats['tier2_max_wait_seconds']/60:6.1f} minutes")
            self.log(f"  Tier 3: {stats['tier3_max_wait_seconds']/60:6.1f} minutes")
            self.log("")
            
            self.log("Wait Times (avg):")
            self.log(f"  Tier 1: {stats['tier1_avg_wait_seconds']/60:6.1f} minutes")
            self.log(f"  Tier 2: {stats['tier2_avg_wait_seconds']/60:6.1f} minutes")
            self.log(f"  Tier 3: {stats['tier3_avg_wait_seconds']/60:6.1f} minutes")
            self.log("")
            
            self.log("Lifetime Stats:")
            self.log(f"  Total enqueued:  {stats['total_enqueued']}")
            self.log(f"  Total dequeued:  {stats['total_dequeued']}")
            self.log(f"  Tier 1 upgrades: {stats['tier1_upgrades']}")
            self.log(f"  Tier 2 upgrades: {stats['tier2_upgrades']}")
            self.log("")
            
            # Show front of each tier
            tier1_snapshot = self.queue.get_tier_snapshot(1, max_items=5)
            tier2_snapshot = self.queue.get_tier_snapshot(2, max_items=5)
            tier3_snapshot = self.queue.get_tier_snapshot(3, max_items=5)
            
            if tier1_snapshot:
                self.log(f"Tier 1 front (next {len(tier1_snapshot)} tools): {', '.join(tier1_snapshot)}")
            if tier2_snapshot:
                self.log(f"Tier 2 front (next {len(tier2_snapshot)} tools): {', '.join(tier2_snapshot)}")
            if tier3_snapshot:
                self.log(f"Tier 3 front (next {len(tier3_snapshot)} tools): {', '.join(tier3_snapshot)}")
            
            self.log("-" * 80)
            
            self.last_log_time = datetime.now()
            
            # Check for alerts
            self.check_alerts(stats)
            
            # Update history
            self.update_history(stats)
            
        except Exception as e:
            self.log(f"ERROR logging stats: {e}")
    
    def check_alerts(self, stats: Dict):
        """Check if any alert conditions are met"""
        if not self.enabled:
            return
        
        current_time = datetime.now()
        
        # Alert 1: Tier 2 wait time exceeded
        tier2_wait_minutes = stats['tier2_max_wait_seconds'] / 60
        if tier2_wait_minutes > self.alert_tier2_wait_minutes:
            if self._should_send_alert('tier2_wait'):
                self.send_alert(
                    f"Tier 2 Wait Time Alert",
                    f"""
                    <p><strong>Alert:</strong> Tier 2 tools are waiting too long in queue.</p>
                    <p><strong>Max wait time:</strong> {tier2_wait_minutes:.1f} minutes</p>
                    <p><strong>Threshold:</strong> {self.alert_tier2_wait_minutes} minutes</p>
                    <p><strong>Tier 2 count:</strong> {stats['tier2']} tools</p>
                    <p>This may indicate Tier 1 is consuming all worker capacity.</p>
                    """
                )
                self.last_alert_time['tier2_wait'] = current_time
        
        # Alert 2: Tier 3 wait time exceeded
        tier3_wait_minutes = stats['tier3_max_wait_seconds'] / 60
        if tier3_wait_minutes > self.alert_tier3_wait_minutes:
            if self._should_send_alert('tier3_wait'):
                self.send_alert(
                    f"Tier 3 Wait Time Alert",
                    f"""
                    <p><strong>Alert:</strong> Tier 3 tools are waiting too long in queue.</p>
                    <p><strong>Max wait time:</strong> {tier3_wait_minutes:.1f} minutes</p>
                    <p><strong>Threshold:</strong> {self.alert_tier3_wait_minutes} minutes</p>
                    <p><strong>Tier 3 count:</strong> {stats['tier3']} tools</p>
                    <p>This may indicate higher tier tools are monopolizing worker capacity.</p>
                    """
                )
                self.last_alert_time['tier3_wait'] = current_time
        
        # Alert 3: Queue size too large (>80% of total tools)
        # Assuming ~250 total tools, alert if queue > 200
        if stats['total'] > 200:
            if self._should_send_alert('queue_size'):
                self.send_alert(
                    f"Queue Size Alert",
                    f"""
                    <p><strong>Alert:</strong> Queue size is unusually large.</p>
                    <p><strong>Queue size:</strong> {stats['total']} tools</p>
                    <p><strong>Tier breakdown:</strong> T1={stats['tier1']}, T2={stats['tier2']}, T3={stats['tier3']}</p>
                    <p>This may indicate workers are processing slower than tools are being added.</p>
                    """
                )
                self.last_alert_time['queue_size'] = current_time
    
    def _should_send_alert(self, alert_type: str) -> bool:
        """Check if alert should be sent (respects cooldown)"""
        if alert_type not in self.last_alert_time:
            return True
        
        elapsed = (datetime.now() - self.last_alert_time[alert_type]).total_seconds()
        return elapsed >= self.alert_cooldown_seconds
    
    def send_alert(self, subject: str, message: str):
        """Send alert email"""
        try:
            import subprocess
            
            current_env = self.config['environment']['current']
            
            if self.config['environment']['broadcast']:
                python_call = self.config[f'{current_env}_python_call']['maestro_python_call']
                recipient = self.config[f'{current_env}_email']['receiver']
                
                timestamp = datetime.now().strftime('%d-%b-%Y %H:%M:%S')
                
                email_body = f"""
                <html>
                <body>
                <h2>Maestro Queue Monitor: {subject}</h2>
                <p><strong>Timestamp:</strong> {timestamp}</p>
                <hr>
                {message}
                </body>
                </html>
                """
                
                email_body = python_utility.remove_non_breaking_space(email_body)
                
                self.log(f"sending alert: {subject}")
                subprocess.run(
                    [python_call, 'email_alert.py', '-email_to', recipient, '-message', email_body, '-subject',subject],
                    check=False
                )
            else:
                self.log(f"alert triggered but broadcast disabled: {subject}")
                
        except Exception as e:
            self.log(f"ERROR sending alert: {e}")
    
    def update_history(self, stats: Dict):
        """Update historical tracking (for trend analysis)"""
        try:
            # Keep last 100 snapshots
            max_history = 100
            
            self.history['queue_sizes'].append({
                'timestamp': datetime.now(),
                'total': stats['total'],
                'tier1': stats['tier1'],
                'tier2': stats['tier2'],
                'tier3': stats['tier3']
            })
            
            self.history['max_wait_times'].append({
                'timestamp': datetime.now(),
                'tier1': stats['tier1_max_wait_seconds'],
                'tier2': stats['tier2_max_wait_seconds'],
                'tier3': stats['tier3_max_wait_seconds']
            })
            
            # Trim if too large
            for key in self.history:
                if len(self.history[key]) > max_history:
                    self.history[key] = self.history[key][-max_history:]
                    
        except Exception as e:
            self.log(f"ERROR updating history: {e}")
    
    def get_summary(self) -> str:
        """Get brief text summary of queue state"""
        counts = self.queue.get_counts()
        stats = self.queue.get_stats()
        
        summary = f"Queue: {counts['total']} tools (T1:{counts['tier1']}, T2:{counts['tier2']}, T3:{counts['tier3']})"
        
        if counts['tier2'] > 0:
            summary += f" | T2 wait: {stats['tier2_max_wait_seconds']/60:.0f}m"
        
        if counts['tier3'] > 0:
            summary += f" | T3 wait: {stats['tier3_max_wait_seconds']/60:.0f}m"
        
        return summary
    
    def get_json_stats(self) -> dict:
        """Get statistics in JSON format (for API/monitoring tools)"""
        stats = self.queue.get_stats()
        counts = self.queue.get_counts()
        
        return {
            'timestamp': datetime.now().isoformat(),
            'counts': counts,
            'wait_times': {
                'tier1_max_minutes': round(stats['tier1_max_wait_seconds'] / 60, 2),
                'tier2_max_minutes': round(stats['tier2_max_wait_seconds'] / 60, 2),
                'tier3_max_minutes': round(stats['tier3_max_wait_seconds'] / 60, 2),
                'tier1_avg_minutes': round(stats['tier1_avg_wait_seconds'] / 60, 2),
                'tier2_avg_minutes': round(stats['tier2_avg_wait_seconds'] / 60, 2),
                'tier3_avg_minutes': round(stats['tier3_avg_wait_seconds'] / 60, 2)
            },
            'lifetime_stats': {
                'total_enqueued': stats['total_enqueued'],
                'total_dequeued': stats['total_dequeued'],
                'tier1_upgrades': stats['tier1_upgrades'],
                'tier2_upgrades': stats['tier2_upgrades']
            }
        }