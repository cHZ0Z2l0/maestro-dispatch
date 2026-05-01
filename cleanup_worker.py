#!/usr/bin/env python3
"""
Maestro Daily Cleanup Worker
Executes stored procedure for statistics aggregation and cleanup.

This worker is spawned once per day by the Maestro orchestration service
to perform database maintenance tasks including:
- Aggregating historical statistics
- Cleaning up old records
- Optimizing database tables

Scheduled to run daily at 5:30 AM.
"""

import sys
import os
import argparse
import time
import traceback
from pathlib import Path
from datetime import datetime

# Import custom utilities
import python_utility
from db_obj import DBObj


# Configuration
logfile = 'cleanup_worker.log'
logPrefix = '[CLEANUP] '

Config = None
Current_Env = None
DB = None

def log(message):
    """Log message with cleanup worker prefix"""
    python_utility.log_message(logPrefix + message, logfile, buffered=False)


class CleanupError(Exception):
    """Custom exception for cleanup failures"""
    pass


def execute_cleanup_procedure():
    """
    Execute the stored procedure sp_aggregate_stats_and_cleanup.
    
    Returns:
        float: Time taken for stored procedure execution in seconds
        
    Raises:
        CleanupError: If stored procedure execution fails
    """
    log("start of execute_cleanup_procedure def")
    
    try:
        start_time = time.time()
        
        # Execute stored procedure
        log("calling stored procedure: sp_aggregate_stats_and_cleanup")
        
        DB.execute_query(
            "BEGIN cim.sp_aggregate_stats_and_cleanup; END;",
            return_results=False
        )
        
        # Commit the transaction
        DB.commit()
        
        duration = time.time() - start_time
        
        log(f"stored procedure completed successfully in {duration:.3f} seconds")
        log("end of execute_cleanup_procedure def")
        
        return duration
        
    except Exception as e:
        log(f"ERROR: stored procedure execution failed: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise CleanupError(f"stored procedure execution failed: {e}")


def send_completion_email(duration, success=True, error_message=None):
    """
    Send email notification about cleanup completion.
    
    Args:
        duration: Execution time in seconds
        success: Whether cleanup succeeded
        error_message: Error details if failed (optional)
    """
    log("start of send_completion_email def")
    
    try:
        if Config['environment']['broadcast']:
            python_call = Config[f'{Current_Env}_python_call']['worker_python_call']
            recipient = Config[f'{Current_Env}_email']['receiver']
            
            timestamp = datetime.now().strftime('%d-%b-%Y %H:%M:%S')
            
            if success:
                subject_line = "Maestro Daily Cleanup - Success"
                status_color = "green"
                status_text = "SUCCESS"
                details = f"<p>The daily cleanup procedure completed successfully in {duration:.2f} seconds.</p>"
            else:
                subject_line = "Maestro Daily Cleanup - FAILED"
                status_color = "red"
                status_text = "FAILED"
                details = f"""
                <p style="color: red;">The daily cleanup procedure failed.</p>
                <p><strong>Error Details:</strong></p>
                <pre>{error_message}</pre>
                """
            
            email_body = f"""
            <html>
            <body>
            <h2>Maestro Daily Cleanup Report</h2>
            <p><strong>Status:</strong> <span style="color: {status_color}; font-weight: bold;">{status_text}</span></p>
            <p><strong>Timestamp:</strong> {timestamp}</p>
            <p><strong>Duration:</strong> {duration:.2f} seconds</p>
            <hr>
            {details}
            </body>
            </html>
            """
            
            email_body = python_utility.remove_non_breaking_space(email_body)
            
            log(f"sending completion email to {recipient}")
            import subprocess
            subprocess.run(
                [python_call, 'email_alert.py', '-email_to', recipient, '-message', email_body, '-subject',subject_line],
                check=False
            )
            log("completion email sent successfully")
        else:
            log("broadcast disabled in config, skipping completion email")
            
    except Exception as e:
        log(f"ERROR: failed to send completion email: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
    
    log("end of send_completion_email def")


def main():
    """
    Main entry point for the cleanup worker.
    
    Exit codes:
        0: Success
        1: Invalid arguments or configuration
        2: Cleanup failed
    """
    global Config, Current_Env, DB, logfile
    
    parser = argparse.ArgumentParser(
        description='Execute daily cleanup stored procedure'
    )
    parser.add_argument(
        '--config',
        type=str,
        default='maestro_config',
        help='Configuration file name (default: maestro_config)'
    )
    parser.add_argument(
        '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    
    args = parser.parse_args()
    
    # Record when worker started
    start_time = datetime.now()
    start_total_time = time.time()
    
    log("=" * 100)
    log("START OF CLEANUP WORKER")
    log("=" * 100)
    
    # Get configured cleanup time for logging
    cleanup_time = "5:30 AM"  # default
    try:
        if args.config:
            temp_config = python_utility.load_config(args.config)
            cleanup_time_str = temp_config['maestro'].get('cleanup_target_time', '05:30')
            cleanup_time = datetime.strptime(cleanup_time_str, "%H:%M").time()
    except:
        pass
    
    log(f"scheduled run time: {cleanup_time} daily")
    log(f"actual start time: {start_time.strftime('%d-%b-%Y %H:%M:%S')}")    
    
    try:
        # Load configuration
        log(f"read config from {args.config}.json")
        Config = python_utility.load_config(args.config)
        
        # Get the current environment from the configuration
        log("get the current env from config file")
        Current_Env = Config['environment']['current']
        log(f"current environment: {Current_Env}")
        
        # Database connection details (use worker_db connection)
        db_username = Config[f'{Current_Env}_worker_db']['username']
        db_password = Config[f'{Current_Env}_worker_db']['password']
        db_dsn = Config[f'{Current_Env}_worker_db']['dsn']
        
        log(f"database DSN: {db_dsn}")
        
        # Connect to database
        log("connecting to database")
        DB = DBObj(db_username, db_password, db_dsn)
        DB.connect()
        log("database connection established")
        
        # Execute cleanup stored procedure
        log("starting cleanup procedure execution...")
        duration = execute_cleanup_procedure()
        
        # Calculate total duration
        total_duration = time.time() - start_total_time
        
        log(f"cleanup summary:")
        log(f"  - stored procedure duration: {duration:.3f}s")
        log(f"  - total worker duration: {total_duration:.3f}s")
        
        # Send success notification email
        send_completion_email(duration, success=True)
        
        log("cleanup worker completed successfully")
        log("=" * 100)
        log("END OF CLEANUP WORKER")
        
        # Disconnect from database
        DB.disconnect()
        
        return 0
        
    except CleanupError as e:
        error_msg = f"Cleanup failed: {e}"
        log(f"ERROR: {error_msg}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        # Calculate duration up to failure point
        total_duration = time.time() - start_total_time
        
        # Send failure notification email
        if Config:
            send_completion_email(
                total_duration, 
                success=False, 
                error_message=f"{error_msg}\n\nTraceback:\n{traceback.format_exc()}"
            )
        
        # Disconnect from database if connected
        if DB:
            try:
                DB.disconnect()
            except:
                pass
        
        log("=" * 100)
        log("END OF CLEANUP WORKER (FAILED)")
        return 2
        
    except Exception as e:
        error_msg = f"Unexpected error: {e}"
        log(f"ERROR: {error_msg}")
        log(f"Type: {type(e)}")
        log(f"Message: {e}")
        log(f"Arguments: {e.args}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        # Calculate duration up to failure point
        total_duration = time.time() - start_total_time
        
        # Send failure notification email
        if Config:
            send_completion_email(
                total_duration,
                success=False,
                error_message=f"{error_msg}\n\nTraceback:\n{traceback.format_exc()}"
            )
        
        # Disconnect from database if connected
        if DB:
            try:
                DB.disconnect()
            except:
                pass
        
        log("=" * 100)
        log("END OF CLEANUP WORKER (FAILED)")
        return 2


if __name__ == '__main__':
    sys.exit(main())
