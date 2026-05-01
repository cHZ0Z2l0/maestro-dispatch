#!/usr/bin/env python3
"""
Maestro Dispatch List Caching System - Main Orchestration Service
Version 3.0 - Queue-Based Architecture (CORRECTED)

This is the main orchestration service that manages the entire dispatch list
caching system using a tiered priority queue. It:
- Maintains a unified queue with 3 tiers (First Class, Business, Economy)
- Separates database refresh from queue refill operations
- Database refresh intervals: Tier 1: 30s, Tier 2: 3.5 days, Tier 3: 12 hours
- Queue refill intervals: Tier 1: 30s, Tier 2: 20 min, Tier 3: 40 min
- Spawns and manages up to 10 concurrent worker processes
- Workers continuously consume from queue (highest priority first)
- Monitors system health and sends alerts
- Handles cold start initialization when cache is stale

The Maestro service runs continuously and ensures all tools have
fresh dispatch lists cached in the database.
"""

import sys
import os
import time
import subprocess
import traceback
import json
import atexit
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Dict, Set, Tuple, Optional
import threading

# Import custom utilities
import python_utility
from db_obj import DBObj
from load_balancer import DispatchLoadBalancer, create_load_balancer_from_config
from tiered_queue import TieredQueue
from queue_monitor import QueueMonitor

# Singleton lock file path
lock_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'locks')
lock_file = os.path.join(lock_dir, 'dispatch_maestro.lock')

def acquire_lock():
    global Config
    global Current_Env
    
    # Load configuration
    log("Loading configuration from maestro_config.json")
    Config = python_utility.load_config('maestro_config')
    Current_Env = Config['environment']['current']
        
    if not os.path.exists(lock_dir):
        os.makedirs(lock_dir)
        
    if os.path.exists(lock_file):
        with open(lock_file, 'r') as f:
            pid = f.read().strip()
        locked_msg = f"Another instance of Maestro Dispatch is already running with PID: {pid}"
        print(locked_msg)
        send_alert_email("Maestro Already Running", locked_msg)
        sys.exit(1)
    else:
        with open(lock_file, 'w') as f:
            f.write(str(os.getpid()))
        atexit.register(release_lock)

def release_lock():
    if os.path.exists(lock_file):
        os.remove(lock_file)

# Configuration
logfile = 'dispatch_maestro.log'
logPrefix = '[MAESTRO] '

Config = None
Current_Env = None
db_connection = None
load_balancer = None
work_queue = None  # TieredQueue instance
queue_monitor = None  # QueueMonitor instance

# Global state tracking - Database Refresh (when we last queried DB)
last_tier1_db_refresh = None
last_tier2_db_refresh = None
last_tier3_db_refresh = None

# Global state tracking - Queue Refill (when we last added to queue)
last_tier1_queue_refill = None
last_tier2_queue_refill = None
last_tier3_queue_refill = None

# Cached tool lists (populated from DB queries)
tier1_tool_list = set()
tier2_tool_list = set()
tier3_tool_list = set()

# Other state
last_heartbeat = None
last_log_health_check = None
last_cleanup_date = None
config_file_mtime = None
config_file_path = None

# Rolling hourly batch_id - format YYMMDD-HH (e.g. 260210-14)
# Updated at the top of each main loop iteration when the hour changes.
# Shared between the main loop and consumer thread so all workers spawned
# within the same hour carry the same batch_id.
current_batch_id = None
current_batch_id_lock = threading.Lock()

# Worker management
active_workers = {}  # tool_name -> (subprocess, start_time, priority_tier, batch_id)
cleanup_process = None
worker_lock = threading.Lock()

# Main loop control
should_shutdown = False
shutdown_lock = threading.Lock()


def log(message):
    """
    Log message with maestro prefix.
    
    Note: Buffering is DISABLED for Maestro (buffered=False) because:
    - Maestro is a long-running service that needs real-time logs for monitoring
    - Logging frequency is low compared to workers (no significant I/O benefit)
    - Real-time logs are critical for debugging and operational visibility
    """
    python_utility.log_message(logPrefix + message, logfile, buffered=False)


class MaestroError(Exception):
    """Custom exception for Maestro failures"""
    pass


def send_heartbeat():
    """
    Send heartbeat signal to monitoring system via email.
    Indicates Maestro service is running and operational.
    """
    global last_heartbeat
    
    try:
        current_time = datetime.now()
        
        # Only send heartbeat email if configured and broadcast is enabled
        if Config['environment']['broadcast']:
            python_call = Config[f"{Current_Env}_python_call"]['maestro_python_call']
            recipient = Config['environment']['email_cim']
            
            with worker_lock:
                active_count = len(active_workers)
            
            # Get queue summary
            queue_summary = queue_monitor.get_summary() if queue_monitor else "N/A"
            
            email_body = f"""
            <html>
            <body>
            <h2>Maestro Service Heartbeat</h2>
            <p><strong>Status:</strong> Running</p>
            <p><strong>Timestamp:</strong> {current_time.strftime('%d-%b-%Y %H:%M:%S')}</p>
            <p><strong>Active Workers:</strong> {active_count}</p>
            <p><strong>Queue Status:</strong> {queue_summary}</p>
            <p><strong>Last Tier 1 DB Refresh:</strong> {last_tier1_db_refresh.strftime('%d-%b-%Y %H:%M:%S') if last_tier1_db_refresh else 'Never'}</p>
            <p><strong>Last Tier 2 DB Refresh:</strong> {last_tier2_db_refresh.strftime('%d-%b-%Y %H:%M:%S') if last_tier2_db_refresh else 'Never'}</p>
            <p><strong>Last Tier 3 DB Refresh:</strong> {last_tier3_db_refresh.strftime('%d-%b-%Y %H:%M:%S') if last_tier3_db_refresh else 'Never'}</p>
            </body>
            </html>
            """
            
            email_body = python_utility.remove_non_breaking_space(email_body)
            
            log(f"sending heartbeat email to {recipient}")
            subprocess.run(
                [python_call, 'email_alert.py', '-email_to', recipient, '-message', email_body],
                check=False
            )
        
        last_heartbeat = current_time
        log(f"heartbeat sent at {current_time.strftime('%d-%b-%Y %H:%M:%S')}")
        
    except Exception as e:
        log(f"WARNING: failed to send heartbeat: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")


def check_log_health():
    """
    Call log_manager.py to check log directory health.
    Runs every 6 hours (configurable).
    """
    global last_log_health_check
    
    try:
        current_time = datetime.now()
        check_interval = Config['maestro'].get('log_health_check_interval', 21600)  # Default: 6 hours
        
        # Check if it's time to run health check
        if last_log_health_check is None or (current_time - last_log_health_check).total_seconds() >= check_interval:
            log("running log directory health check...")
            
            python_call = Config[f"{Current_Env}_python_call"]['maestro_python_call']
            
            # Call log_manager in report mode with JSON output
            result = subprocess.run(
                [python_call, 'log_manager.py', '--report', '--json'],
                capture_output=True,
                text=True,
                timeout=60
            )
            
            if result.returncode == 0:
                stdout = result.stdout.strip()
                json_start = stdout.find('{')
                if json_start == -1:
                    raise ValueError("No JSON found in log_manager output")
                
                json_text = stdout[json_start:]
                
                # Parse JSON report
                report = json.loads(json_text)
                
                # Log summary
                log(f"log health check completed:")
                log(f"  - total files: {report['total_files']}")
                log(f"  - total size: {report['total_size_mb']:.1f} MB")
                log(f"  - files needing rotation: {report['statistics']['files_need_rotation']}")
                log(f"  - issues detected: {len(report.get('issues', []))}")
                
                # Send alert if issues found
                if report.get('issues'):
                    issue_summary = "\n".join([f"- {issue['message']}" for issue in report['issues']])
                    send_alert_email(
                        "Log Directory Health Issues",
                        f"<p>Issues detected in log directory:</p><pre>{issue_summary}</pre>"
                    )
                
                last_log_health_check = current_time
            else:
                log(f"WARNING: log health check failed with exit code {result.returncode}")
                log(f"stderr: {result.stderr}")
                
    except Exception as e:
        log(f"ERROR: failed to run log health check: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")


def send_alert_email(subject, message):
    """
    Send alert email to operations team
    
    Args:
        subject: Email subject line
        message: Email body (can be HTML)
    """
    log("start of send_alert_email def")
    
    try:
        if Config['environment']['broadcast']:
            python_call = Config[f"{Current_Env}_python_call"]['maestro_python_call']
            recipient = Config[f'{Current_Env}_email']['receiver']
            
            timestamp = datetime.now().strftime('%d-%b-%Y %H:%M:%S')
            
            email_body = f"""
            <html>
            <body>
            <h2>Maestro Alert: {subject}</h2>
            <p><strong>Timestamp:</strong> {timestamp}</p>
            <hr>
            {message}
            </body>
            </html>
            """
            
            email_body = python_utility.remove_non_breaking_space(email_body)
            
            log(f"sending alert email to {recipient}")
            subprocess.Popen(
                [python_call, 'email_alert.py', '-email_to', recipient, '-message', email_body, '-subject', subject],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL
            )
            log("alert email sent successfully")
        else:
            log("broadcast disabled in config, skipping alert email")
            
    except Exception as e:
        log(f"ERROR: failed to send alert email: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
    
    log("end of send_alert_email def")


def check_and_reload_config():
    """
    Check if the configuration file has been modified and reload it if necessary.
    Also checks for shutdown flag after reload.

    Returns:
        bool: True if config was reloaded, False if no changes detected
    """
    global Config, config_file_mtime, config_file_path, load_balancer
    global should_shutdown

    if config_file_path is None:
        return False
    
    try:
        # Get current modification time of config file
        current_mtime = config_file_path.stat().st_mtime
        
        # Check if file has been modified
        if config_file_mtime is None or current_mtime > config_file_mtime:
            if config_file_mtime is not None:
                # File has changed since last check
                log("=" * 40)
                log("CONFIGURATION FILE CHANGE DETECTED")
                log("=" * 40)
                log(f"config file: {config_file_path}")
                log(f"last modified: {datetime.fromtimestamp(current_mtime).strftime('%d-%b-%Y %H:%M:%S')}")
                log(f"previous check: {datetime.fromtimestamp(config_file_mtime).strftime('%d-%b-%Y %H:%M:%S')}")
                log("reloading configuration...")
                
                sys.stdout.write("DEBUG: Log call returned. Starting old_config copy...\n")
                sys.stdout.flush()
                
                # Save old config for comparison
                old_config = {
                    'max_workers': Config['maestro']['max_concurrent_workers'],
                    'tier1_db_interval': Config['maestro']['refresh_interval_tier1'],
                    'tier2_db_interval': Config['maestro']['refresh_interval_tier2'],
                    'tier3_db_interval': Config['maestro']['refresh_interval_tier3'],
                    'tier1_refill_interval': Config['maestro']['tier1_queue_refill_interval'],
                    'tier2_refill_interval': Config['maestro']['tier2_queue_refill_interval'],
                    'tier3_refill_interval': Config['maestro']['tier3_queue_refill_interval'],
                    'command_timeout': Config['maestro']['command_timeout'],
                    'heartbeat_interval': Config['maestro']['heartbeat_interval'],
                    'load_balancing_enabled': Config['maestro']['load_balancing']['enabled'],
                    'shutdown': Config['maestro'].get('shutdown', False)
                }
                
                sys.stdout.write("DEBUG: Attempting to read config file via load_config...\n")
                sys.stdout.flush()
                
                # Reload configuration
                Config = python_utility.load_config('maestro_config')
                
                sys.stdout.write("DEBUG: load_config finished successfully.\n")
                sys.stdout.flush()
                
                # ============================================================
                # SHUTDOWN FLAG CHECK - Check immediately after config reload
                # ============================================================
                if check_shutdown_flag(Config):
                    log_shutdown_flag_warning()
                    log("Setting shutdown flag - Maestro will stop after current workers complete...")
                    
                    lock_acquired = shutdown_lock.acquire(timeout=5)
                    if lock_acquired:
                        try:
                            should_shutdown = True
                        finally:
                            shutdown_lock.release()
                            
                    else:
                        log("WARNING: Could not acquire shutdown_lock for config reload. Retrying next cycle.")
                        
                    return True  # Config was reloaded
                
                # Log configuration changes
                log("configuration reloaded successfully")
                log("")
                log("configuration comparison:")
                
                # Check for significant changes
                changes_detected = False
                
                if Config['maestro']['max_concurrent_workers'] != old_config['max_workers']:
                    log(f"  - max_concurrent_workers: {old_config['max_workers']} -> {Config['maestro']['max_concurrent_workers']}")
                    changes_detected = True
                
                if Config['maestro']['refresh_interval_tier1'] != old_config['tier1_db_interval']:
                    log(f"  - refresh_interval_tier1: {old_config['tier1_db_interval']} -> {Config['maestro']['refresh_interval_tier1']}")
                    changes_detected = True
                
                if Config['maestro']['refresh_interval_tier2'] != old_config['tier2_db_interval']:
                    log(f"  - refresh_interval_tier2: {old_config['tier2_db_interval']} -> {Config['maestro']['refresh_interval_tier2']}")
                    changes_detected = True
                
                if Config['maestro']['refresh_interval_tier3'] != old_config['tier3_db_interval']:
                    log(f"  - refresh_interval_tier3: {old_config['tier3_db_interval']} -> {Config['maestro']['refresh_interval_tier3']}")
                    changes_detected = True
                
                if Config['maestro']['tier1_queue_refill_interval'] != old_config['tier1_refill_interval']:
                    log(f"  - tier1_queue_refill_interval: {old_config['tier1_refill_interval']} -> {Config['maestro']['tier1_queue_refill_interval']}")
                    changes_detected = True
                
                if Config['maestro']['tier2_queue_refill_interval'] != old_config['tier2_refill_interval']:
                    log(f"  - tier2_queue_refill_interval: {old_config['tier2_refill_interval']} -> {Config['maestro']['tier2_queue_refill_interval']}")
                    changes_detected = True
                
                if Config['maestro']['tier3_queue_refill_interval'] != old_config['tier3_refill_interval']:
                    log(f"  - tier3_queue_refill_interval: {old_config['tier3_refill_interval']} -> {Config['maestro']['tier3_queue_refill_interval']}")
                    changes_detected = True
                
                if Config['maestro']['command_timeout'] != old_config['command_timeout']:
                    log(f"  - command_timeout: {old_config['command_timeout']} -> {Config['maestro']['command_timeout']}")
                    changes_detected = True
                
                if Config['maestro']['heartbeat_interval'] != old_config['heartbeat_interval']:
                    log(f"  - heartbeat_interval: {old_config['heartbeat_interval']} -> {Config['maestro']['heartbeat_interval']}")
                    changes_detected = True
                    
                if Config['maestro']['load_balancing']['enabled'] != old_config['load_balancing_enabled']:
                    log(f"  - load_balancing: {old_config['load_balancing_enabled']} -> {Config['maestro']['load_balancing']['enabled']}")
                    changes_detected = True
                    
                    if Config['maestro']['load_balancing']['enabled']:
                        log("load balancing ENABLED - initializing load balancer for dispatch servers...")
                        print("DEBUG: Initializing load balancer...")
                        load_balancer = create_load_balancer_from_config(Config)
                        lb_stats = load_balancer.get_usage_stats()
                        log(f"load balancer initialized:")
                        log(f"  - total dispatchers: {lb_stats['total_dispatchers']}")
                        log(f"  - servers: {len(lb_stats['servers'])}")
                        log(f"  - ports per server: {len(lb_stats['ports'])}")
                    else:
                        log("load balancing DISABLED - using single dispatch server mode")
                        load_balancer = None
                        
                if not changes_detected:
                    log("  - no significant maestro configuration changes detected")
                
                log("")
                log("NOTE: database connection changes require restart to update")
                log("=" * 40)
                
                # Send notification email about config reload
                send_alert_email(
                    "Configuration Reloaded",
                    f"""
                    <p>The Maestro configuration file has been reloaded due to detected changes.</p>
                    <p><strong>Config File:</strong> {config_file_path}</p>
                    <p><strong>Modified:</strong> {datetime.fromtimestamp(current_mtime).strftime('%d-%b-%Y %H:%M:%S')}</p>
                    <p><strong>Note:</strong> Some changes (load balancer, database connections) require a service restart.</p>
                    """
                )
                
            # Update stored modification time
            config_file_mtime = current_mtime
            return True
        
        return False
        
    except Exception as e:
        log(f"ERROR: failed to check/reload configuration: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        return False


def get_tier1_tools() -> Set[str]:
    """
    Query database for tools with recent product movements (last 10 minutes).
    These are high-priority tools that need frequent refresh.
    
    Tier 1: High Priority (Real-time Changes)
    - Tools with product movements in last 10 minutes
    - Data source: Database event system
    - Query frequency: Every 30 seconds
    - Refresh priority: Highest
    
    Returns:
        Set of tool names
    """
    log("start of get_tier1_tools def")
    
    try:
        header, rows = db_connection.execute_sql_file('get_tier1_tools', return_results=True, sql_directory='sql/dm')
        
        tier1_tools = set()
        for row in rows:
            eqpid = row[0]
            if eqpid:
                tier1_tools.add(eqpid)
        
        log(f"found {len(tier1_tools)} Tier 1 (high priority) tools")
        
        if tier1_tools:
            sample = list(tier1_tools)[:10]
            log(f"Tier 1 tools sample: {', '.join(sample)}{'...' if len(tier1_tools) > 10 else ''}")
        
        log("end of get_tier1_tools def")
        return tier1_tools
        
    except Exception as e:
        log(f"ERROR: failed to get Tier 1 tools: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        send_alert_email("Database Query Error - Tier 1", f"<pre>{traceback.format_exc()}</pre>")
        return set()


def get_tier2_tools() -> Set[str]:
    """
    Query database for tools with high usage based on client request history.
    These are medium-priority tools.
    
    Tier 2: Medium Priority (High Usage)
    - Tools with high call volume
    - Data source: Client request database or que_stats_usage table
    - Query frequency: Every 3.5 days
    - Refresh priority: Medium
    
    Returns:
        Set of tool names
    """
    log("start of get_tier2_tools def")
    
    try:
        header, rows = db_connection.execute_sql_file('get_tier2_tools', return_results=True, sql_directory='sql/dm')
        
        tier2_tools = set()
        for row in rows:
            tool_name = row[0]
            if tool_name:
                tier2_tools.add(tool_name)
        
        log(f"found {len(tier2_tools)} Tier 2 (medium priority) tools")
        
        log("end of get_tier2_tools def")
        return tier2_tools
        
    except Exception as e:
        log(f"ERROR: failed to get Tier 2 tools: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        send_alert_email("Database Query Error - Tier 2", f"<pre>{traceback.format_exc()}</pre>")
        return set()


def get_all_tools() -> Set[str]:
    """
    Get list of all tools that need dispatch lists.
    
    Tier 3: Low Priority (Baseline)
    - All remaining tools not in Tier 1 or Tier 2
    - Ensures all tools eventually refresh
    - Query frequency: Every 12 hours
    - Refresh priority: Baseline
    
    Returns:
        Set of all tool names
    """
    log("start of get_all_tools def")
    
    try:
        header, rows = db_connection.execute_sql_file('get_station_cfg', return_results=True, sql_directory='sql/dm')
        
        all_tools = set()
        for row in rows:
            tool_name = row[0]
            if tool_name:
                all_tools.add(tool_name)
        
        log(f"found {len(all_tools)} total tools in database")
        
        log("end of get_all_tools def")
        return all_tools
        
    except Exception as e:
        log(f"ERROR: failed to get all tools: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        send_alert_email("Database Query Error - All Tools", f"<pre>{traceback.format_exc()}</pre>")
        
        # Fallback to configuration file
        log("WARNING: falling back to configuration file for tool list")
        config_tools = set()
        if 'tier1_tools' in Config['tool_priorities']:
            config_tools.update(Config['tool_priorities']['tier1_tools'])
            config_tools.update(Config['tool_priorities']['tier2_tools'])
            config_tools.update(Config['tool_priorities']['tier3_tools'])
        
        log(f"loaded {len(config_tools)} tools from configuration")
        return config_tools


def refill_tier1_queue():
    """
    Refill Tier 1 queue from cached tier1_tool_list.
    
    For Tier 1, this adds/upgrades tools to the front section of queue.
    """
    log("=" * 80)
    log("REFILLING TIER 1 QUEUE")
    log("=" * 80)
    
    added = 0
    skipped = 0
    
    for tool in tier1_tool_list:
        was_added = work_queue.add_tier1_tool(tool)
        
        if was_added:
            added += 1
        else:
            skipped += 1
    
    counts = work_queue.get_counts()
    log(f"Tier 1 refill complete:")
    log(f"  - Tools in cached list: {len(tier1_tool_list)}")
    log(f"  - Added/Upgraded: {added}")
    log(f"  - Skipped (already in T1): {skipped}")
    log(f"  - Queue state: T1={counts['tier1']}, T2={counts['tier2']}, T3={counts['tier3']}, Total={counts['total']}")


def refill_tier2_queue():
    """
    Refill Tier 2 queue from cached tier2_tool_list.
    
    Only adds tools that aren't already in queue (any tier).
    If Tier 2 section is empty before 20 minutes, it stays empty until refill time.
    """
    log("=" * 80)
    log("REFILLING TIER 2 QUEUE")
    log("=" * 80)
    
    added = 0
    skipped = 0
    
    for tool in tier2_tool_list:
        was_added = work_queue.add_tier2_tool(tool)
        
        if was_added:
            added += 1
        else:
            skipped += 1
    
    counts = work_queue.get_counts()
    log(f"Tier 2 refill complete:")
    log(f"  - Tools in cached list: {len(tier2_tool_list)}")
    log(f"  - Added: {added}")
    log(f"  - Skipped (already in queue): {skipped}")
    log(f"  - Queue state: T1={counts['tier1']}, T2={counts['tier2']}, T3={counts['tier3']}, Total={counts['total']}")


def refill_tier3_queue():
    """
    Refill Tier 3 queue from cached tier3_tool_list.
    
    Only adds tools that aren't already in queue (any tier).
    If Tier 3 section is empty before 40 minutes, it stays empty until refill time.
    """
    log("=" * 80)
    log("REFILLING TIER 3 QUEUE")
    log("=" * 80)
    
    added = 0
    skipped = 0
    
    for tool in tier3_tool_list:
        was_added = work_queue.add_tier3_tool(tool)
        
        if was_added:
            added += 1
        else:
            skipped += 1
    
    counts = work_queue.get_counts()
    log(f"Tier 3 refill complete:")
    log(f"  - Tools in cached list: {len(tier3_tool_list)}")
    log(f"  - Added: {added}")
    log(f"  - Skipped (already in queue): {skipped}")
    log(f"  - Queue state: T1={counts['tier1']}, T2={counts['tier2']}, T3={counts['tier3']}, Total={counts['total']}")


def needs_cold_start_initialization() -> bool:
    """
    Check if we need full initialization (cold start).
    
    Checks que_displist table:
    - If empty > need initialization
    - If last update > 10 minutes ago > need initialization
    
    Returns:
        True if initialization needed, False otherwise
    """
    log("checking if cold start initialization is needed...")
    
    try:
        staleness_threshold = Config['maestro'].get('cold_start_staleness_minutes', 10)
        
        # Query que_displist table for most recent entry
        header, rows = db_connection.execute_sql_file('get_last_dispatch_pull', return_results=True, sql_directory='sql/dm')
        
        if not rows or rows[0][0] is None:
            log("que_displist table is EMPTY > cold start needed")
            return True
        
        last_update = rows[0][0]  # datetime object
        staleness_minutes = (datetime.now() - last_update).total_seconds() / 60
        
        log(f"que_displist last update: {last_update.strftime('%d-%b-%Y %H:%M:%S')}")
        log(f"staleness: {staleness_minutes:.1f} minutes")
        log(f"threshold: {staleness_threshold} minutes")
        
        if staleness_minutes > staleness_threshold:
            log(f"que_displist is STALE (>{staleness_threshold} min) > cold start needed")
            return True
        
        log("que_displist is fresh > no cold start needed")
        return False
        
    except Exception as e:
        log(f"ERROR checking cold start status: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        # Assume initialization needed if we can't check
        log("assuming cold start needed due to error")
        return True


def spawn_cleanup_worker() -> subprocess.Popen:
    """
    Spawn a cleanup worker process to execute daily stored procedure.
    
    Returns:
        subprocess.Popen object for the worker process
    """
    try:
        python_call = Config[f"{Current_Env}_python_call"]['worker_python_call']
        config_name = 'maestro_config'
        
        cmd = [
            python_call,
            'cleanup_worker.py',
            '--config', config_name
        ]
        
        log(f"spawning cleanup worker (scheduled: {Config['maestro']['cleanup_target_time']} daily)")
        
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True
        )
        
        log(f"cleanup worker spawned (PID: {process.pid})")
        return process
        
    except Exception as e:
        error_msg = f"failed to spawn cleanup worker: {e}"
        log(f"ERROR: {error_msg}")
        log(f"Traceback:\n{traceback.format_exc()}")
        send_alert_email("Cleanup Worker Spawn Failed", f"<pre>{traceback.format_exc()}</pre>")
        raise MaestroError(error_msg)


def spawn_worker(tool_name: str, priority_tier: int, batch_id: str, queue_wait_time: float = 0.0) -> subprocess.Popen:
    """
    Spawn a worker process to generate dispatch list for a specific tool.
    
    Args:
        tool_name: The tool to generate dispatch list for
        priority_tier: 1 (High), 2 (Medium), or 3 (Low)
        batch_id: Batch identifier for tracking
        queue_wait_time: Time the tool spent waiting in queue (seconds)
        
    Returns:
        subprocess.Popen object for the worker process
    """
    try:
        python_call = Config[f"{Current_Env}_python_call"]['worker_python_call']
        config_name = 'maestro_config'
        
        # Get dispatcher assignment from load balancer
        if load_balancer is not None:
            dispatch_server, dispatch_port = load_balancer.get_next_dispatcher()
        else:
            dispatch_server = Config['maestro']['dispatch_server']
            dispatch_port = Config['maestro']['dispatch_port']
        
        cmd = [
            python_call,
            'fetch_tool_dispatch.py',
            tool_name,
            '--config', config_name,
            '--dispatch-server', dispatch_server,
            '--dispatch-port', dispatch_port,
            '--priority-tier', str(priority_tier),
            '--batch-id', batch_id
        ]
        
        if queue_wait_time > 0:
            cmd.extend(['--queue-time', str(queue_wait_time)])
        
        log(f"spawning worker: {tool_name} (T{priority_tier}, {dispatch_server}:{dispatch_port}, batch:{batch_id})")
        
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True
        )
        
        return process
        
    except Exception as e:
        error_msg = f"failed to spawn worker for tool {tool_name}: {e}"
        log(f"ERROR: {error_msg}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise MaestroError(error_msg)


def monitor_workers() -> int:
    """
    Monitor active workers and handle completed processes.
    
    Returns:
        Number of workers that completed
    """
    global cleanup_process
    
    with worker_lock:
        completed_tools = []
        
        for tool_name, (process, start_time, priority_tier, batch_id) in active_workers.items():
            return_code = process.poll()
            
            if return_code is not None:
                # Process has completed
                completed_tools.append(tool_name)
                
                duration = time.time() - start_time
                
                if return_code == 0:
                    log(f"worker completed: {tool_name} (T{priority_tier}, {duration:.1f}s, batch:{batch_id})")
                else:
                    log(f"WARNING: worker failed: {tool_name} (T{priority_tier}, exit:{return_code}, batch:{batch_id})")
        
        # Remove completed workers
        for tool_name in completed_tools:
            del active_workers[tool_name]
        
        # Monitor cleanup process
        if cleanup_process and cleanup_process.poll() is not None:
            log(f"cleanup worker completed (PID: {cleanup_process.pid})")
            cleanup_process = None
        
        return len(completed_tools)


def worker_consumer_thread():
    """
    Background thread that continuously consumes from queue and spawns workers.
    
    This thread runs in the background and:
    1. Waits for queue to have items
    2. Checks if worker slots available
    3. Pops tool from queue
    4. Reads current_batch_id at spawn time (rolling hourly value set by main loop)
    5. Spawns worker for that tool
    6. Repeats
    
    batch_id is read dynamically from the global current_batch_id each time a
    worker is spawned, so all workers launched within the same clock hour share
    the same hourly bucket (format YYMMDD-HH, e.g. 260210-14).
    """
    global should_shutdown
    
    log("[CONSUMER] Worker consumer thread started")
    
    max_concurrent_workers = Config['maestro']['max_concurrent_workers']
    
    while True:
        # Check for shutdown signal
        with shutdown_lock:
            if should_shutdown:
                log("[CONSUMER] Shutdown signal received, exiting consumer thread")
                break
        
        # Check if we have worker slots available
        with worker_lock:
            current_workers = len(active_workers)
        
        if current_workers >= max_concurrent_workers:
            # All slots full, wait a bit
            time.sleep(1)
            continue
        
        # Check if queue has items
        if work_queue.is_empty():
            # Queue empty, wait a bit
            time.sleep(1)
            continue
        
        # Pop next tool from queue
        result = work_queue.pop()
        
        if result is None:
            # Queue became empty between check and pop
            time.sleep(1)
            continue
        
        tool_name, tier, enqueued_at = result
        queue_wait_time = (datetime.now() - enqueued_at).total_seconds()
        
        # Read the current hourly batch_id at spawn time
        with current_batch_id_lock:
            batch_id = current_batch_id
        
        # Spawn worker
        try:
            process = spawn_worker(tool_name, tier, batch_id, queue_wait_time)
            
            with worker_lock:
                active_workers[tool_name] = (process, time.time(), tier, batch_id)
                
            log(f"[CONSUMER] Spawned worker for {tool_name} (T{tier}, batch:{batch_id}, waited {queue_wait_time:.1f}s, workers: {current_workers + 1}/{max_concurrent_workers})")
            
        except MaestroError as e:
            log(f"[CONSUMER] ERROR: Failed to spawn worker for {tool_name}: {e}")
            # Tool removed from queue but worker failed to spawn
            # It will be re-added on next tier refresh
        
        # Small delay to avoid tight loop
        time.sleep(0.1)
    
    log("[CONSUMER] Worker consumer thread exited")


def cold_start_initialization():
    """
    Perform cold start initialization.
    
    Loads all tiers into queue and processes everything once
    to ensure que_displist table is fresh.
    """
    global tier1_tool_list, tier2_tool_list, tier3_tool_list
    global last_tier1_db_refresh, last_tier2_db_refresh, last_tier3_db_refresh
    global last_tier1_queue_refill, last_tier2_queue_refill, last_tier3_queue_refill
    global current_batch_id
    
    log("=" * 80)
    log("COLD START INITIALIZATION")
    log("=" * 80)
    log("Queue is empty or stale, performing full initialization...")
    
    try:
        # Get all tiers from database
        log("Fetching all tool lists from database...")
        tier3_tool_list = get_all_tools()
        tier2_tool_list = get_tier2_tools()
        tier1_tool_list = get_tier1_tools()
        
        # Mark DB refresh timestamps
        current_time = datetime.now()
        last_tier3_db_refresh = current_time
        last_tier2_db_refresh = current_time
        last_tier1_db_refresh = current_time
        
        log(f"Tool lists retrieved:")
        log(f"  - Tier 1: {len(tier1_tool_list)} tools")
        log(f"  - Tier 2: {len(tier2_tool_list)} tools")
        log(f"  - Tier 3: {len(tier3_tool_list)} tools")
        
        # Build initial queue (T3 > T2 > T1)
        log("Building initial queue...")
        
        for tool in tier3_tool_list:
            work_queue.add_tier3_tool(tool)
        
        for tool in tier2_tool_list:
            work_queue.add_tier2_tool(tool)
        
        for tool in tier1_tool_list:
            work_queue.add_tier1_tool(tool)
        
        # Mark queue refill timestamps
        last_tier3_queue_refill = current_time
        last_tier2_queue_refill = current_time
        last_tier1_queue_refill = current_time
        
        counts = work_queue.get_counts()
        log(f"Initial queue built: T1={counts['tier1']}, T2={counts['tier2']}, T3={counts['tier3']}, Total={counts['total']}")
        
        # Set initial hourly batch_id before starting consumer thread
        with current_batch_id_lock:
            current_batch_id = datetime.now().strftime('%y%m%d-%H')
        log(f"Starting consumer thread for initialization (batch: {current_batch_id})")
        
        consumer = threading.Thread(
            target=worker_consumer_thread,
            args=(),
            daemon=True,
            name="InitConsumer"
        )
        consumer.start()
        
        # Wait for queue to empty (all tools processed)
        log("Processing all tools (this may take a while)...")
        
        last_log_time = time.time()
        log_interval = 30  # Log progress every 30 seconds
        
        while not work_queue.is_empty():
            # Monitor workers
            monitor_workers()
            
            # Log progress periodically
            if time.time() - last_log_time >= log_interval:
                counts = work_queue.get_counts()
                with worker_lock:
                    active_count = len(active_workers)
                log(f"  Initialization progress: Queue={counts['total']} remaining, Workers={active_count} active")
                last_log_time = time.time()
            
            time.sleep(5)
        
        # Wait for all workers to complete
        log("Queue empty, waiting for remaining workers to complete...")
        
        while True:
            monitor_workers()
            
            with worker_lock:
                remaining_workers = len(active_workers)
            
            if remaining_workers == 0:
                break
            
            log(f"  Waiting for {remaining_workers} workers to complete...")
            time.sleep(5)
        
        log("=" * 80)
        log("COLD START INITIALIZATION COMPLETE")
        log("=" * 80)
        
    except Exception as e:
        log(f"ERROR during cold start initialization: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        send_alert_email("Cold Start Initialization Failed", f"<pre>{traceback.format_exc()}</pre>")
        raise


def rotate_own_log():
    """
    Rotate the dispatch_maestro.log file if it exceeds the configured size threshold.
    Calls logCleaner.ps1 (PowerShell) as a blocking subprocess so Maestro waits
    for completion before resuming -- avoids file contention from external scheduling.

    Config keys used (under 'maestro'):
        log_cleaner_path              : full path to logCleaner.ps1
        maestro_log_rotation_size_mb  : size threshold in MB (default: 50, min: 10)
        maestro_log_max_backups       : number of backups to keep (default: 5, min: 2)
    """
    log("start of rotate_own_log def")

    try:
        script_dir = os.path.dirname(os.path.abspath(__file__))
        log_file_path = os.path.join(script_dir, logfile)  # 'dispatch_maestro.log'

        # Pull settings from config
        log_cleaner_path = Config['maestro'].get('log_cleaner_path', r'C:\Task\logCleaner\logCleaner.ps1')
        max_size_mb      = Config['maestro'].get('maestro_log_rotation_size_mb', 50)
        max_backups      = Config['maestro'].get('maestro_log_max_backups', 5)

        # Enforce logCleaner.ps1 minimums (it will reject anything below these)
        max_size_mb = max(max_size_mb, 10)
        max_backups = max(max_backups, 2)

        # Safety checks before calling
        if not os.path.isfile(log_file_path):
            log(f"WARNING: log file not found, skipping rotation: {log_file_path}")
            return
        if not os.path.isfile(log_cleaner_path):
            log(f"WARNING: logCleaner.ps1 not found, skipping rotation: {log_cleaner_path}")
            return

        cmd = [
            'powershell.exe',
            '-NonInteractive',
            '-ExecutionPolicy', 'Bypass',
            '-File', log_cleaner_path,
            '-logFilePath', log_file_path,
            '-maxLogSize', str(max_size_mb),
            '-maxBackups', str(max_backups)
        ]

        log(f"rotating maestro log via logCleaner.ps1 (threshold: {max_size_mb}MB, max backups: {max_backups})")
        log(f"log file  : {log_file_path}")
        log(f"cleaner   : {log_cleaner_path}")

        # BLOCKING call -- Maestro waits here until logCleaner.ps1 finishes
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=120  # 2-minute safety timeout
        )

        if result.returncode == 0:
            log("log rotation completed successfully")
            if result.stdout.strip():
                log(f"logCleaner output: {result.stdout.strip()}")
        else:
            log(f"WARNING: logCleaner.ps1 exited with code {result.returncode}")
            if result.stderr.strip():
                log(f"logCleaner stderr: {result.stderr.strip()}")

    except subprocess.TimeoutExpired:
        log("WARNING: log rotation timed out after 120 seconds, skipping")
    except Exception as e:
        log(f"ERROR in rotate_own_log: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")

    log("end of rotate_own_log def")
    

def main_loop():
    """
    Main orchestration loop that runs continuously.
    
    The loop:
    - Database refreshes: Tier 1 (30s), Tier 2 (3.5 days), Tier 3 (12 hours)
    - Queue refills: Tier 1 (30s), Tier 2 (20 min), Tier 3 (40 min)
    - Worker consumer thread continuously processes queue
    - Monitors queue health and sends alerts
    """
    global last_tier1_db_refresh, last_tier2_db_refresh, last_tier3_db_refresh
    global last_tier1_queue_refill, last_tier2_queue_refill, last_tier3_queue_refill
    global tier1_tool_list, tier2_tool_list, tier3_tool_list
    global last_cleanup_date, cleanup_process, should_shutdown, current_batch_id
    
    log("start of main_loop")
    
    # Get intervals from config
    tier1_db_interval = Config['maestro']['refresh_interval_tier1']
    tier2_db_interval = Config['maestro']['refresh_interval_tier2']
    tier3_db_interval = Config['maestro']['refresh_interval_tier3']
    
    tier1_refill_interval = Config['maestro']['tier1_queue_refill_interval']
    tier2_refill_interval = Config['maestro']['tier2_queue_refill_interval']
    tier3_refill_interval = Config['maestro']['tier3_queue_refill_interval']
    
    heartbeat_interval = Config['maestro']['heartbeat_interval']
    cleanup_target_time_str = Config['maestro'].get('cleanup_target_time', '05:30')
    cleanup_target_time = datetime.strptime(cleanup_target_time_str, "%H:%M").time()
    
    log(f"Database refresh intervals:")
    log(f"  - Tier 1: {tier1_db_interval} seconds ({tier1_db_interval/60:.1f} min)")
    log(f"  - Tier 2: {tier2_db_interval} seconds ({tier2_db_interval/3600/24:.1f} days)")
    log(f"  - Tier 3: {tier3_db_interval} seconds ({tier3_db_interval/3600:.1f} hours)")
    log(f"Queue refill intervals:")
    log(f"  - Tier 1: {tier1_refill_interval} seconds ({tier1_refill_interval/60:.1f} min)")
    log(f"  - Tier 2: {tier2_refill_interval} seconds ({tier2_refill_interval/60:.1f} min)")
    log(f"  - Tier 3: {tier3_refill_interval} seconds ({tier3_refill_interval/60:.1f} min)")
    log(f"Heartbeat interval: {heartbeat_interval} seconds")
    log(f"Daily cleanup time: {cleanup_target_time}")
    
    # Set initial hourly batch_id and start consumer thread
    with current_batch_id_lock:
        current_batch_id = datetime.now().strftime('%y%m%d-%H')
    log(f"Initial batch_id: {current_batch_id} (rolls over each clock hour)")
    consumer = threading.Thread(
        target=worker_consumer_thread,
        args=(),
        daemon=True,
        name="Consumer"
    )
    consumer.start()
    log(f"Started worker consumer thread")
    
    iteration = 0
    
    while True:
        try:
            iteration += 1
            current_time = datetime.now()
            
            log(f"{'=' * 100}")
            log(f"MAIN LOOP ITERATION {iteration}")
            log(f"{'=' * 100}")
            
            # Roll batch_id over when the clock hour changes
            new_batch_id = current_time.strftime('%y%m%d-%H')
            with current_batch_id_lock:
                if current_batch_id != new_batch_id:
                    log(f"batch_id rolled over: {current_batch_id} -> {new_batch_id}")
                    current_batch_id = new_batch_id
            
            # Check for shutdown
            with shutdown_lock:
                if should_shutdown:
                    log("Shutdown signal received in main loop")
                    break
            
            # Monitor workers
            completed = monitor_workers()
            if completed > 0:
                log(f"Cleaned up {completed} completed workers")
            
            # ============================================================
            # TIER 1: DB Refresh (every 30 seconds)
            # ============================================================
            if last_tier1_db_refresh is None or (current_time - last_tier1_db_refresh).total_seconds() >= tier1_db_interval:
                if check_and_reload_config(): # Check config changes during T1 refresh
                    # Update tier1_interval in case it changed
                    tier1_db_interval = Config['maestro']['refresh_interval_tier1']
                    tier2_db_interval = Config['maestro']['refresh_interval_tier2'] # 3.5 * 24 * 60 * 60 Twice per week = 3.5 days
                    tier3_db_interval = Config['maestro']['refresh_interval_tier3'] # 12 * 60 * 60  every 12 hours
                    
                    tier1_refill_interval = Config['maestro']['tier1_queue_refill_interval']
                    tier2_refill_interval = Config['maestro']['tier2_queue_refill_interval']
                    tier3_refill_interval = Config['maestro']['tier3_queue_refill_interval']
                    
                    heartbeat_interval = Config['maestro']['heartbeat_interval']
                    cleanup_target_time_str = Config['maestro'].get('cleanup_target_time', '05:30')
                    cleanup_target_time = datetime.strptime(cleanup_target_time_str, "%H:%M").time()
                tier1_tool_list = get_tier1_tools()
                last_tier1_db_refresh = current_time
                log(f"Tier 1 DB refresh complete: {len(tier1_tool_list)} tools in cached list")
            
            # TIER 1: Queue Refill (every 30 seconds, same as DB)
            if last_tier1_queue_refill is None or (current_time - last_tier1_queue_refill).total_seconds() >= tier1_refill_interval:
                refill_tier1_queue()
                last_tier1_queue_refill = current_time
            
            # ============================================================
            # TIER 2: DB Refresh (every 3.5 days)
            # ============================================================
            if last_tier2_db_refresh is None or (current_time - last_tier2_db_refresh).total_seconds() >= tier2_db_interval:
                tier2_tool_list = get_tier2_tools()
                last_tier2_db_refresh = current_time
                log(f"Tier 2 DB refresh complete: {len(tier2_tool_list)} tools in cached list")
            
            # TIER 2: Queue Refill (every 20 minutes)
            if last_tier2_queue_refill is None or (current_time - last_tier2_queue_refill).total_seconds() >= tier2_refill_interval:
                refill_tier2_queue()
                last_tier2_queue_refill = current_time
            
            # ============================================================
            # TIER 3: DB Refresh (every 12 hours)
            # ============================================================
            if last_tier3_db_refresh is None or (current_time - last_tier3_db_refresh).total_seconds() >= tier3_db_interval:
                tier3_tool_list = get_all_tools()
                last_tier3_db_refresh = current_time
                log(f"Tier 3 DB refresh complete: {len(tier3_tool_list)} tools in cached list")
            
            # TIER 3: Queue Refill (every 40 minutes)
            if last_tier3_queue_refill is None or (current_time - last_tier3_queue_refill).total_seconds() >= tier3_refill_interval:
                refill_tier3_queue()
                last_tier3_queue_refill = current_time
            
            # ============================================================
            # Other periodic tasks
            # ============================================================
            
            # Daily cleanup
            current_date = current_time.date()
            current_clock_time = current_time.time()
            
            if current_clock_time >= cleanup_target_time and last_cleanup_date != current_date and cleanup_process is None:
                log(f"Time for daily cleanup: {current_clock_time} on {current_date}")
                try:
                    rotate_own_log()  # blocking -- waits for logCleaner.ps1 to finish before proceeding
                    cleanup_process = spawn_cleanup_worker()
                    last_cleanup_date = current_date
                except MaestroError as e:
                    log(f"ERROR: Failed to spawn cleanup worker: {e}")
            
            # Heartbeat
            if last_heartbeat is None or (current_time - last_heartbeat).total_seconds() >= heartbeat_interval:
                send_heartbeat()
            
            # Log health check
            check_log_health()
            
            # Queue monitoring
            if queue_monitor and queue_monitor.should_log_stats():
                queue_monitor.log_stats()
            
            # Log current state
            counts = work_queue.get_counts()
            with worker_lock:
                active_count = len(active_workers)
            
            log(f"State: Queue={counts['total']} (T1:{counts['tier1']}, T2:{counts['tier2']}, T3:{counts['tier3']}), Workers={active_count}/{Config['maestro']['max_concurrent_workers']}")
            
            # Sleep
            time.sleep(5)
            
            if iteration >1000:
                iteration = 0
            
        except KeyboardInterrupt:
            log("Keyboard interrupt received, shutting down...")
            with shutdown_lock:
                should_shutdown = True
            break
            
        except Exception as e:
            log(f"ERROR in main loop: {e}")
            log(f"Traceback:\n{traceback.format_exc()}")
            send_alert_email("Main Loop Error", f"<pre>{traceback.format_exc()}</pre>")
            time.sleep(60)
    
    log("end of main_loop")


def check_shutdown_flag(config: dict) -> bool:
    """
    Check if shutdown flag is set in configuration.
    
    Args:
        config: Configuration dictionary to check
        
    Returns:
        True if shutdown requested, False otherwise
    """
    return config.get('maestro', {}).get('shutdown', False)

	
def log_shutdown_flag_warning():
    """
    Log a very clear, unambiguous message when shutdown flag is detected.
    Makes it obvious what happened and exactly how to fix it.
    """
    config_path = config_file_path if config_file_path else 'config/maestro_config.json'
    
    log("=" * 100)
    log("MAESTRO SHUTDOWN FLAG IS SET TO TRUE")
    log("=" * 100)
    log("")
    log("Maestro has detected that the shutdown flag is set to true in the configuration file.")
    log("Maestro will NOT start (or will stop) until this flag is changed.")
    log("")
    log(f"Configuration file location:")
    log(f"  {config_path}")
    log("")
    log("To fix this, open the configuration file and find this setting:")
    log("")
    log('      "shutdown": true    <-- CHANGE THIS')
    log("")
    log("Change it to:")
    log("")
    log('      "shutdown": false   <-- TO THIS')
    log("")
    log("Then save the file and restart Maestro.")
    log("")
    log("=" * 100)

	
def initialize_system():
    """
    Initialize the Maestro system.
    
    Returns:
        bool: True if initialization successful, False otherwise
    """
    global Config, Current_Env, db_connection, load_balancer, work_queue, queue_monitor
    global config_file_mtime, config_file_path
    global tier1_tool_list, tier2_tool_list, tier3_tool_list
    global last_tier1_db_refresh, last_tier2_db_refresh, last_tier3_db_refresh
    global last_tier1_queue_refill, last_tier2_queue_refill, last_tier3_queue_refill
    
    log("=" * 100)
    log("MAESTRO DISPATCH LIST CACHING SYSTEM v3.0 - QUEUE-BASED ARCHITECTURE")
    log("=" * 100)
    
    try:
        # Load configuration
        log("Loading configuration from maestro_config.json")
        Config = python_utility.load_config('maestro_config')
        
        # Set up config file monitoring
        script_dir = Path(__file__).parent
        config_dir = script_dir / "config"
        config_file_path = config_dir / "maestro_config.json"
        
        if config_file_path.exists():
            config_file_mtime = config_file_path.stat().st_mtime
            log(f"Config file monitoring enabled: {config_file_path}")
            log(f"Config last modified: {datetime.fromtimestamp(config_file_mtime).strftime('%d-%b-%Y %H:%M:%S')}")
        else:
            log(f"WARNING: Config file not found: {config_file_path}")
            config_file_path = None
            config_file_mtime = None
		
        # ============================================================
        # SHUTDOWN FLAG CHECK - Must be FIRST check after config load
        # ============================================================
        if check_shutdown_flag(Config):
            log_shutdown_flag_warning()
            return False  # Abort initialization immediately
        
        # Get current environment
        Current_Env = Config['environment']['current']
        log(f"Current environment: {Current_Env}")
        
        # Initialize work queue
        log("Initializing tiered work queue...")
        work_queue = TieredQueue()
        log("Work queue initialized")
        
        # Initialize queue monitor
        log("Initializing queue monitor...")
        queue_monitor = QueueMonitor(Config, work_queue)
        log(f"Queue monitor initialized (enabled: {queue_monitor.enabled})")
        
        # Check if load balancing enabled
        load_balancing_enabled = Config['maestro'].get('load_balancing', {}).get('enabled', False)
        
        if load_balancing_enabled:
            log("Load balancing ENABLED - initializing load balancer...")
            load_balancer = create_load_balancer_from_config(Config)
            
            lb_stats = load_balancer.get_usage_stats()
            log(f"Load balancer initialized:")
            log(f"  - Total dispatchers: {lb_stats['total_dispatchers']}")
            log(f"  - Servers: {', '.join(lb_stats['servers'])}")
            log(f"  - Ports: {', '.join(lb_stats['ports'])}")
            log(f"  - Max concurrent workers: {Config['maestro']['max_concurrent_workers']}")
        else:
            log("Load balancing DISABLED - single server mode")
            load_balancer = None
            log(f"  - Server: {Config['maestro']['dispatch_server']}")
            log(f"  - Port: {Config['maestro']['dispatch_port']}")
        
        # Connect to database
        log("Connecting to database...")
        db_username = Config[f'{Current_Env}_maestro_db']['username']
        db_password = Config[f'{Current_Env}_maestro_db']['password']
        db_dsn = Config[f'{Current_Env}_maestro_db']['dsn']
        
        db_connection = DBObj(db_username, db_password, db_dsn)
        db_connection.connect()
        log("Database connection established")
        log(f"Database DSN: {db_dsn}")
        
        # Verify status_tool.exe
        status_tool_exe = Config['maestro']['status_tool_exe']
        if not Path(status_tool_exe).exists():
            raise MaestroError(f"status_tool.exe not found: {status_tool_exe}")
        log(f"status_tool.exe verified: {status_tool_exe}")
        
        # Verify database tables
        log("Verifying database tables...")
        try:
            db_connection.execute_query(
                "SELECT COUNT(*) FROM cim.que_displist@cim WHERE ROWNUM = 1",
                return_results=True
            )
            log("que_displist table verified")
            
            db_connection.execute_query(
                "SELECT COUNT(*) FROM cim.que_stats_usage@cim WHERE ROWNUM = 1",
                return_results=True
            )
            log("que_stats_usage table verified")
        except Exception as e:
            log(f"WARNING: Database table verification failed: {e}")
        
        # Check if cold start initialization needed
        if needs_cold_start_initialization():
            cold_start_initialization()
        else:
            log("No cold start needed, performing initial tier refresh...")
            
            # Do initial DB refresh of all tiers
            tier3_tool_list = get_all_tools()
            tier2_tool_list = get_tier2_tools()
            tier1_tool_list = get_tier1_tools()
            
            # Mark DB refresh timestamps
            current_time = datetime.now()
            last_tier3_db_refresh = current_time
            last_tier2_db_refresh = current_time
            last_tier1_db_refresh = current_time
            
            # Do initial queue refills
            refill_tier3_queue()
            refill_tier2_queue()
            refill_tier1_queue()
            
            # Mark queue refill timestamps
            last_tier3_queue_refill = current_time
            last_tier2_queue_refill = current_time
            last_tier1_queue_refill = current_time
        
        # Send startup notification
        log("Sending startup notification...")
        
        startup_message = f"""
        <p>The Maestro Dispatch List Caching System v3.0 (Queue-Based) has started successfully.</p>
        <p><strong>Environment:</strong> {Current_Env}</p>
        <p><strong>Database:</strong> {db_dsn}</p>
        <p><strong>Architecture:</strong> Tiered Priority Queue (Airplane Boarding Model)</p>
        <p><strong>Load Balancing:</strong> {'ENABLED' if load_balancing_enabled else 'DISABLED'}</p>
        <p><strong>Max Concurrent Workers:</strong> {Config['maestro']['max_concurrent_workers']}</p>
        <p><strong>Database Refresh Intervals:</strong></p>
        <ul>
            <li>Tier 1: {Config['maestro']['refresh_interval_tier1']} seconds</li>
            <li>Tier 2: {Config['maestro']['refresh_interval_tier2']} seconds ({Config['maestro']['refresh_interval_tier2']/3600/24:.1f} days)</li>
            <li>Tier 3: {Config['maestro']['refresh_interval_tier3']} seconds ({Config['maestro']['refresh_interval_tier3']/3600:.1f} hours)</li>
        </ul>
        <p><strong>Queue Refill Intervals:</strong></p>
        <ul>
            <li>Tier 1: {Config['maestro']['tier1_queue_refill_interval']} seconds</li>
            <li>Tier 2: {Config['maestro']['tier2_queue_refill_interval']} seconds ({Config['maestro']['tier2_queue_refill_interval']/60:.0f} min)</li>
            <li>Tier 3: {Config['maestro']['tier3_queue_refill_interval']} seconds ({Config['maestro']['tier3_queue_refill_interval']/60:.0f} min)</li>
        </ul>
        <p><strong>Status:</strong> Ready to process dispatch lists</p>
        """
        
        send_alert_email("Maestro Service Started (v3.0)", startup_message)
        
        log("Initialization completed successfully")
        return True
        
    except Exception as e:
        log(f"FATAL ERROR during initialization: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        try:
            send_alert_email("Maestro Initialization Failed", f"<pre>{traceback.format_exc()}</pre>")
        except:
            pass
        
        return False


def shutdown_system():
    """
    Gracefully shutdown the Maestro system.
    """
    global db_connection, should_shutdown
    
    log("=" * 100)
    log("MAESTRO SYSTEM - SHUTTING DOWN")
    log("=" * 100)
    
    try:
        # Signal shutdown
        with shutdown_lock:
            should_shutdown = True
        
        log("Shutdown signal sent to all threads")
        
        # Wait for active workers
        log("Waiting for active workers to complete...")
        
        timeout = 300  # 5 minutes
        start_time = time.time()
        
        while True:
            monitor_workers()
            
            with worker_lock:
                remaining = len(active_workers)
            
            if remaining == 0:
                break
            
            elapsed = time.time() - start_time
            if elapsed > timeout:
                log(f"WARNING: Timeout waiting for workers, {remaining} still active")
                
                # Terminate remaining workers
                with worker_lock:
                    for tool_name, (process, start, tier, batch_id) in active_workers.items():
                        log(f"Terminating worker for {tool_name}")
                        try:
                            process.terminate()
                        except:
                            pass
                break
            
            log(f"Waiting for {remaining} workers... ({int(elapsed)}s elapsed)")
            time.sleep(5)
        
        # Disconnect from database
        if db_connection:
            log("Disconnecting from database...")
            # Run disconnect in a thread with timeout
            # cx_Oracle connection.close() can hang if network is degraded
            disconnect_thread = threading.Thread(
                target=db_connection.disconnect,
                daemon=True
            )
            disconnect_thread.start()
            disconnect_thread.join(timeout=10)  # Wait max 10 seconds
			
            if disconnect_thread.is_alive():
                log("WARNING: Database disconnect timed out after 10s, forcing shutdown")
            else:
                log("Database disconnected successfully")
        
        # Log final queue stats
        if queue_monitor:
            log("Final queue statistics:")
            queue_monitor.log_stats()
        
        # Send shutdown notification
        send_alert_email(
            "Maestro Service Stopped",
            "<p>The Maestro Dispatch List Caching System has shut down gracefully.</p>"
        )
        
        log("Shutdown completed successfully")
        
    except Exception as e:
        log(f"ERROR during shutdown: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")


def main():
    """
    Main entry point for the Maestro service.
    
    Exit codes:
        0: Normal shutdown
        1: Initialization failed
        2: Runtime error
    """
    try:
        # Initialize system
        if not initialize_system():
            log("Initialization failed, exiting")
            return 1
        
        # Run main loop
        main_loop()
        
        # Graceful shutdown
        shutdown_system()
        
        return 0
        
    except KeyboardInterrupt:
        log("Keyboard interrupt received")
        shutdown_system()
        return 0
        
    except Exception as e:
        log(f"FATAL ERROR: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        try:
            send_alert_email("Maestro Fatal Error", f"<pre>{traceback.format_exc()}</pre>")
        except:
            pass
        
        return 2


if __name__ == '__main__':
    acquire_lock()
    atexit.register(release_lock)
    sys.exit(main())