#!/usr/bin/env python3
"""
Log Management Worker for Maestro System
Version 2.0

This script manages rotation, compression, and archiving of worker log files.

MODES:
------
1. Report Mode (--report):
   - Scans log directory and reports statistics
   - Returns metrics in text or JSON format
   - Takes NO action (safe to run anytime)
   - Called by Maestro every 6 hours for health monitoring

2. Cleanup Mode (--cleanup):
   - Rotates files > threshold (default: 5MB)
   - Compresses rotated files immediately using ZIP
   - Archives compressed files to monthly directories (format: YYYYMM-MON)
   - Deletes archives older than retention period (default: 90 days)
   - Sends summary email after completion

SCHEDULING:
-----------
This script is designed to run via Windows Task Scheduler or cron for cleanup.
Maestro calls it in report mode for monitoring.

Windows Task Scheduler:
    Task Name: Maestro Log Cleanup
    Schedule: Daily at 2:00 AM
    Command: C:\Task\DispatchMaestro\venv\Scripts\python.exe
    Arguments: C:\Task\DispatchMaestro\log_manager.py --cleanup
    Run whether user is logged on or not

Linux Cron:
    0 2 * * * /path/to/python /path/to/log_manager.py --cleanup

USAGE:
------
# Report current status (text format)
python log_manager.py --report

# Report current status (JSON format for Maestro)
python log_manager.py --report --json

# Report with detailed actions that would be taken
python log_manager.py --report --verbose

# Run cleanup (rotate, compress, archive, delete)
python log_manager.py --cleanup

# Run cleanup with verbose output
python log_manager.py --cleanup --verbose

# Custom thresholds
python log_manager.py --cleanup --max-size 10  # 10 MB threshold
python log_manager.py --report --max-size 10

# Specific actions only
python log_manager.py --cleanup --rotate-only
python log_manager.py --cleanup --compress-only

COMPRESSION FORMAT:
-------------------
Uses ZIP format for Windows compatibility (native support, no additional software required).
Archives are organized in monthly folders with format: YYYYMM-MON (e.g., 202602-Feb)

Example archive structure:
    logs/archive/
    ├── 202601-Jan/
    │   ├── maestro_worker_TOOL1.log.1.zip
    │   ├── maestro_worker_TOOL1.log.2.zip
    │   └── ...
    └── 202602-Feb/
        └── ...
"""

import sys
import os
import argparse
import json
import shutil
import traceback
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Dict, Tuple

# Import custom utilities
import python_utility

# Configuration
logfile = 'log_manager.log'
logPrefix = '[LOG_MGR] '

Config = None
Current_Env = None

def log(message):
    """Log message with log manager prefix"""
    python_utility.log_message(logPrefix + message, logfile, buffered=False)


class LogFileInfo:
    """Information about a single log file"""
    def __init__(self, filepath: Path):
        self.filepath = filepath
        self.filename = filepath.name
        self.size_bytes = filepath.stat().st_size
        self.size_mb = self.size_bytes / (1024 * 1024)
        self.modified_time = datetime.fromtimestamp(filepath.stat().st_mtime)
        self.age_hours = (datetime.now() - self.modified_time).total_seconds() / 3600
        self.age_days = self.age_hours / 24
    
    def __repr__(self):
        return f"LogFileInfo({self.filename}, {self.size_mb:.1f}MB, {self.age_hours:.1f}h old)"


class LogDirectoryReport:
    """Report on the entire log directory"""
    def __init__(self, log_dir: Path, config: dict):
        self.log_dir = log_dir
        self.config = config
        self.timestamp = datetime.now()
        
        # Scan directory
        self.files = self._scan_directory()
        
        # Calculate statistics
        self.total_files = len(self.files)
        self.total_size_bytes = sum(f.size_bytes for f in self.files)
        self.total_size_mb = self.total_size_bytes / (1024 * 1024)
        
        # Find largest files
        self.largest_files = sorted(self.files, key=lambda f: f.size_bytes, reverse=True)[:10]
        
        # Categorize files by size
        self.files_over_50mb = [f for f in self.files if f.size_mb > 50]
        self.files_over_20mb = [f for f in self.files if f.size_mb > 20]
        self.files_over_10mb = [f for f in self.files if f.size_mb > 10]
        
        # Get thresholds from config
        rotation_threshold = config.get('log_management', {}).get('cleanup', {}).get('rotation_threshold_mb', 5)
        
        # Files that need action
        self.files_need_rotation = [f for f in self.files if f.size_mb > rotation_threshold and not f.filename.endswith('.zip')]
        self.files_need_compression = self._find_files_needing_compression(0)  # 0 = immediate compression
        
        # Check last cleanup time
        self.last_cleanup_time = self._get_last_cleanup_time()
        if self.last_cleanup_time:
            self.hours_since_cleanup = (self.timestamp - self.last_cleanup_time).total_seconds() / 3600
        else:
            self.hours_since_cleanup = None
        
        # Detect issues
        self.issues = self._detect_issues()
    
    def _scan_directory(self) -> List[LogFileInfo]:
        """Scan log directory for all .log files"""
        files = []
        
        if not self.log_dir.exists():
            log(f"WARNING: log directory does not exist: {self.log_dir}")
            return files
        
        # Find all .log files (including rotated .log.1, .log.2, etc.)
        for filepath in self.log_dir.glob('*.log*'):
            if filepath.is_file():
                try:
                    files.append(LogFileInfo(filepath))
                except Exception as e:
                    log(f"WARNING: failed to read file {filepath}: {e}")
        
        return files
    
    def _find_files_needing_compression(self, compress_after_days: int) -> List[LogFileInfo]:
        """Find rotated files that should be compressed"""
        files = []
        
        for f in self.files:
            # Look for rotated files (.log.1, .log.2, etc.) that aren't already compressed
            # Compress immediately - no waiting period needed
            if '.log.' in f.filename and not f.filename.endswith('.zip'):
                files.append(f)
        
        return files
    
    def _get_last_cleanup_time(self) -> datetime:
        """Try to determine when cleanup last ran by checking log_manager.log"""
        log_mgr_log = self.log_dir.parent / 'log_manager.log'
        
        if not log_mgr_log.exists():
            return None
        
        try:
            # Read last few lines of log_manager.log to find last cleanup
            with open(log_mgr_log, 'r') as f:
                lines = f.readlines()
            
            # Search backwards for cleanup completion
            for line in reversed(lines[-100:]):  # Check last 100 lines
                if 'cleanup completed successfully' in line.lower():
                    # Extract timestamp from log line [DD-Mon-YYYY HH:MM:SS]
                    import re
                    match = re.search(r'\[(\d{2}-\w{3}-\d{4} \d{2}:\d{2}:\d{2})\]', line)
                    if match:
                        timestamp_str = match.group(1)
                        return datetime.strptime(timestamp_str, '%d-%b-%Y %H:%M:%S')
            
            return None
            
        except Exception as e:
            log(f"WARNING: could not read last cleanup time: {e}")
            return None
    
    def _detect_issues(self) -> List[Dict]:
        """Detect issues with log directory"""
        issues = []
        
        # Get alert thresholds from config
        reporting_config = self.config.get('log_management', {}).get('reporting', {})
        alert_thresholds = reporting_config.get('alert_thresholds', {})
        
        file_warning_mb = alert_thresholds.get('file_size_warning_mb', 20)
        file_critical_mb = alert_thresholds.get('file_size_critical_mb', 50)
        total_warning_gb = alert_thresholds.get('total_size_warning_gb', 5)
        cleanup_overdue_hours = alert_thresholds.get('cleanup_overdue_hours', 36)
        
        # Issue 1: Oversized files
        for f in self.files:
            if f.size_mb > file_critical_mb:
                issues.append({
                    'type': 'oversized_file_critical',
                    'severity': 'critical',
                    'file': f.filename,
                    'size_mb': round(f.size_mb, 1),
                    'threshold_mb': file_critical_mb,
                    'message': f"File {f.filename} is {f.size_mb:.1f} MB (critical threshold: {file_critical_mb} MB)"
                })
            elif f.size_mb > file_warning_mb:
                issues.append({
                    'type': 'oversized_file_warning',
                    'severity': 'warning',
                    'file': f.filename,
                    'size_mb': round(f.size_mb, 1),
                    'threshold_mb': file_warning_mb,
                    'message': f"File {f.filename} is {f.size_mb:.1f} MB (warning threshold: {file_warning_mb} MB)"
                })
        
        # Issue 2: Total directory size too large
        if self.total_size_mb / 1024 > total_warning_gb:
            issues.append({
                'type': 'total_size_exceeded',
                'severity': 'warning',
                'total_size_gb': round(self.total_size_mb / 1024, 2),
                'threshold_gb': total_warning_gb,
                'message': f"Log directory is {self.total_size_mb/1024:.1f} GB (limit: {total_warning_gb} GB)"
            })
        
        # Issue 3: Cleanup overdue
        if self.hours_since_cleanup is not None and self.hours_since_cleanup > cleanup_overdue_hours:
            issues.append({
                'type': 'cleanup_overdue',
                'severity': 'warning',
                'hours_since_cleanup': round(self.hours_since_cleanup, 1),
                'threshold_hours': cleanup_overdue_hours,
                'message': f"Log cleanup last ran {self.hours_since_cleanup:.1f} hours ago (expected: every 24 hours). Check Task Scheduler!"
            })
        
        return issues
    
    def to_dict(self) -> dict:
        """Convert report to dictionary (for JSON output)"""
        return {
            'timestamp': self.timestamp.isoformat(),
            'total_files': self.total_files,
            'total_size_mb': round(self.total_size_mb, 2),
            'largest_files': [
                {
                    'filename': f.filename,
                    'size_mb': round(f.size_mb, 1),
                    'age_hours': round(f.age_hours, 1),
                    'last_modified': f.modified_time.isoformat()
                }
                for f in self.largest_files[:5]
            ],
            'statistics': {
                'files_over_50mb': len(self.files_over_50mb),
                'files_over_20mb': len(self.files_over_20mb),
                'files_over_10mb': len(self.files_over_10mb),
                'files_need_rotation': len(self.files_need_rotation),
                'files_need_compression': len(self.files_need_compression)
            },
            'last_cleanup_run': self.last_cleanup_time.isoformat() if self.last_cleanup_time else None,
            'hours_since_cleanup': round(self.hours_since_cleanup, 1) if self.hours_since_cleanup is not None else None,
            'issues': self.issues
        }
    
    def to_text(self, verbose: bool = False) -> str:
        """Convert report to human-readable text"""
        lines = []
        
        lines.append("=" * 80)
        lines.append("LOG MANAGEMENT REPORT")
        lines.append("=" * 80)
        lines.append(f"Timestamp: {self.timestamp.strftime('%d-%b-%Y %H:%M:%S')}")
        lines.append("")
        
        lines.append("SUMMARY:")
        lines.append(f"  Total files: {self.total_files}")
        lines.append(f"  Total size: {self.total_size_mb:.1f} MB ({self.total_size_mb/1024:.2f} GB)")
        if self.largest_files:
            lines.append(f"  Largest file: {self.largest_files[0].filename} ({self.largest_files[0].size_mb:.1f} MB)")
        lines.append("")
        
        lines.append("FILES BY SIZE:")
        lines.append(f"  Over 50 MB: {len(self.files_over_50mb)} files")
        lines.append(f"  Over 20 MB: {len(self.files_over_20mb)} files")
        lines.append(f"  Over 10 MB: {len(self.files_over_10mb)} files")
        lines.append("")
        
        if self.last_cleanup_time:
            lines.append(f"LAST CLEANUP: {self.last_cleanup_time.strftime('%d-%b-%Y %H:%M:%S')} ({self.hours_since_cleanup:.1f} hours ago)")
        else:
            lines.append("LAST CLEANUP: Unknown (check log_manager.log)")
        lines.append("")
        
        # Show issues
        if self.issues:
            lines.append("ISSUES DETECTED:")
            for issue in self.issues:
                severity = issue['severity'].upper()
                lines.append(f"  [{severity}] {issue['message']}")
            lines.append("")
        else:
            lines.append("STATUS: OK (no issues detected)")
            lines.append("")
        
        # Verbose mode: show what actions would be taken
        if verbose:
            lines.append("-" * 80)
            lines.append("ACTIONS THAT WOULD BE TAKEN IF CLEANUP RUNS NOW:")
            lines.append("-" * 80)
            lines.append("")
            
            if self.files_need_rotation:
                lines.append(f"ROTATION ({len(self.files_need_rotation)} files):")
                for f in self.files_need_rotation[:10]:  # Show max 10
                    lines.append(f"  -> {f.filename} ({f.size_mb:.1f} MB)")
                if len(self.files_need_rotation) > 10:
                    lines.append(f"  ... and {len(self.files_need_rotation) - 10} more")
                lines.append("")
            else:
                lines.append("ROTATION: No files need rotation")
                lines.append("")
            
            if self.files_need_compression:
                lines.append(f"COMPRESSION ({len(self.files_need_compression)} files):")
                for f in self.files_need_compression[:10]:  # Show max 10
                    lines.append(f"  -> {f.filename} ({f.size_mb:.1f} MB)")
                if len(self.files_need_compression) > 10:
                    lines.append(f"  ... and {len(self.files_need_compression) - 10} more")
                lines.append("")
            else:
                lines.append("COMPRESSION: No rotated files need compression")
                lines.append("")
        
        # Show top 5 largest files
        if self.largest_files:
            lines.append("TOP 5 LARGEST FILES:")
            for i, f in enumerate(self.largest_files[:5], 1):
                lines.append(f"  {i}. {f.filename}: {f.size_mb:.1f} MB (age: {f.age_hours:.1f} hours)")
            lines.append("")
        
        lines.append("=" * 80)
        
        return "\n".join(lines)


def generate_report(log_dir: Path, config: dict, output_format: str = 'text', verbose: bool = False) -> str:
    """
    Generate a report on log directory status.
    
    Args:
        log_dir: Path to log directory
        config: Configuration dictionary
        output_format: 'text' or 'json'
        verbose: Include detailed actions that would be taken
        
    Returns:
        Report as string (text or JSON)
    """
    log("=" * 80)
    log("GENERATING LOG DIRECTORY REPORT")
    log("=" * 80)
    log(f"log directory: {log_dir}")
    log(f"output format: {output_format}")
    log(f"verbose: {verbose}")
    
    try:
        report = LogDirectoryReport(log_dir, config)
        
        if output_format == 'json':
            output = json.dumps(report.to_dict(), indent=2)
            json.loads(output)
            log("JSON report generated successfully")
            log(f"JSON payload preview: {output[:500]}...")
        else:
            output = report.to_text(verbose=verbose)
        
        log(f"report generated: {report.total_files} files, {report.total_size_mb:.1f} MB total")
        if report.issues:
            log(f"WARNING: {len(report.issues)} issues detected")
        else:
            log("status: OK")
        
        return output
        
    except Exception as e:
        log(f"ERROR: failed to generate report: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        
        # Return error in appropriate format
        if output_format == 'json':
            error_report = {
                'error': str(e),
                'timestamp': datetime.now().isoformat()
            }
            return json.dumps(error_report, indent=2)
        else:
            return f"ERROR: Failed to generate report: {e}"


def rotate_file(filepath: Path, backup_count: int = 3):
    """
    Rotate a log file: file.log -> file.log.1 -> file.log.2 -> ...
    
    Args:
        filepath: Path to file to rotate
        backup_count: Number of backups to keep
    """
    log(f"rotating file: {filepath.name}")
    
    try:
        # Delete oldest backup if it exists
        oldest = Path(f"{filepath}.{backup_count}")
        if oldest.exists():
            oldest.unlink()
            log(f"  deleted oldest backup: {oldest.name}")
        
        # Rotate existing backups: .2 -> .3, .1 -> .2
        for i in range(backup_count - 1, 0, -1):
            src = Path(f"{filepath}.{i}")
            dst = Path(f"{filepath}.{i + 1}")
            if src.exists():
                src.rename(dst)
                log(f"  renamed {src.name} -> {dst.name}")
        
        # Rotate current log to .1
        if filepath.exists():
            dst = Path(f"{filepath}.1")
            filepath.rename(dst)
            log(f"  renamed {filepath.name} -> {dst.name}")
        
        log(f"rotation complete: {filepath.name}")
        
    except Exception as e:
        log(f"ERROR: failed to rotate {filepath.name}: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise


def compress_file(filepath: Path):
    """
    Compress a file using ZIP and delete the original.
    
    Args:
        filepath: Path to file to compress
    """
    log(f"compressing file: {filepath.name}")
    
    try:
        import zipfile
        
        output_path = Path(f"{filepath}.zip")
        
        # Create ZIP file with compression
        with zipfile.ZipFile(output_path, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as z:
            z.write(filepath, filepath.name)
        
        # Get compression ratio
        original_size = filepath.stat().st_size
        compressed_size = output_path.stat().st_size
        ratio = (1 - compressed_size / original_size) * 100
        
        log(f"  compressed {original_size / 1024:.1f} KB -> {compressed_size / 1024:.1f} KB ({ratio:.1f}% reduction)")
        
        # Delete original
        filepath.unlink()
        log(f"compression complete: {filepath.name} -> {output_path.name}")
        
    except Exception as e:
        log(f"ERROR: failed to compress {filepath.name}: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise


def archive_file(filepath: Path, archive_dir: Path, batch_id: str = None):
    """
    Move a compressed file to archive directory (organized by month and batch).
    
    Renames file to remove 'maestro_worker_' prefix and rotation number (.1, .2, .3),
    adds timestamp to prevent overwrites.
    
    Example:
      Input:  maestro_worker_TOOL_ABC.log.1.zip
      Output: TOOL_ABC.log.zip
    
    Folder format: YYYYMM-MON\YYMMDD-HHMMSS\
    
    Args:
        filepath: Path to compressed file (e.g., maestro_worker_TOOL1.log.1.zip)
        archive_dir: Base archive directory
        batch_id: Batch identifier for this cleanup run (format: YYMMDD-HHMMSS)
    """
    log(f"archiving file: {filepath.name}")
    
    try:
        # Parse filename to extract tool name
        # Input: maestro_worker_TOOL_ABC.log.1.zip
        # Remove .zip extension
        name_without_zip = filepath.stem  # maestro_worker_TOOL_ABC.log.1
        
        # Remove 'maestro_worker_' prefix
        if name_without_zip.startswith('maestro_worker_'):
            name_without_prefix = name_without_zip[len('maestro_worker_'):]  # TOOL_ABC.log.1
        else:
            name_without_prefix = name_without_zip
        
        # Remove rotation number (.1, .2, .3) if present
        # Split on '.log' to get: ['TOOL_ABC', '.1'] or ['TOOL_ABC', '']
        parts = name_without_prefix.split('.log')
        if len(parts) >= 1:
            tool_name = parts[0]  # TOOL_ABC
        else:
            tool_name = name_without_prefix
        
        # Create new filename: TOOL_ABC.log.zip (no timestamp needed since batch folder provides uniqueness)
        new_filename = f"{tool_name}.log.zip"

        # Create monthly subdirectory: YYYYMM-MON (e.g., 202602-Feb)
        archive_time = datetime.now()
        monthly_dir = archive_dir / archive_time.strftime('%Y%m-%b')
        
        # Create batch subdirectory within monthly folder
        if batch_id:
            batch_dir = monthly_dir / batch_id
        else:
            # Fallback if no batch_id provided (use current timestamp)
            batch_dir = monthly_dir / archive_time.strftime('%y%m%d-%H%M%S')
        
        batch_dir.mkdir(parents=True, exist_ok=True)
        
        # Move file to archive with new name
        dst = batch_dir / new_filename
        shutil.move(str(filepath), str(dst))
        
        log(f"  renamed: {filepath.name} -> {new_filename}")
        log(f"  archived to: {monthly_dir.name}/{batch_dir.name}/{new_filename}")
        log(f"archive complete")
        
    except Exception as e:
        log(f"ERROR: failed to archive {filepath.name}: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise


def cleanup_old_archives(archive_dir: Path, retention_days: int = 90):
    """
    Delete archive directories older than retention period.
    
    Args:
        archive_dir: Base archive directory
        retention_days: Number of days to keep archives
    """
    log(f"cleaning up old archives (retention: {retention_days} days)")
    
    if not archive_dir.exists():
        log("archive directory does not exist, skipping")
        return
    
    cutoff_date = datetime.now() - timedelta(days=retention_days)
    deleted_count = 0
    deleted_size = 0
    
    try:
        # Find all monthly subdirectories
        for monthly_dir in archive_dir.iterdir():
            if not monthly_dir.is_dir():
                continue
            
            # Parse directory name (YYYYMM-MON format, e.g., 202602-Feb)
            try:
                # Extract YYYYMM part (first 6 characters)
                year_month = monthly_dir.name[:6]
                dir_date = datetime.strptime(year_month, '%Y%m')
            except (ValueError, IndexError):
                log(f"WARNING: skipping non-standard directory: {monthly_dir.name}")
                continue
            
            # Check if directory is old enough to delete
            if dir_date < cutoff_date:
                # Calculate size of directory
                dir_size = sum(f.stat().st_size for f in monthly_dir.rglob('*') if f.is_file())
                
                # Delete directory
                shutil.rmtree(monthly_dir)
                
                deleted_count += 1
                deleted_size += dir_size
                
                log(f"  deleted archive directory: {monthly_dir.name} ({dir_size / (1024*1024):.1f} MB)")
        
        if deleted_count > 0:
            log(f"cleanup complete: deleted {deleted_count} archive directories, freed {deleted_size / (1024*1024):.1f} MB")
        else:
            log("no old archives to delete")
        
    except Exception as e:
        log(f"ERROR: failed to cleanup old archives: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise


def run_cleanup(log_dir: Path, config: dict, verbose: bool = False, rotate_only: bool = False, compress_only: bool = False):
    """
    Run full cleanup: rotate, compress, archive, delete old archives.
    
    Args:
        log_dir: Path to log directory
        config: Configuration dictionary
        verbose: Print detailed progress
        rotate_only: Only rotate files (skip compression/archiving)
        compress_only: Only compress files (skip rotation)
    """
    log("=" * 80)
    log("STARTING LOG CLEANUP")
    log("=" * 80)
    log(f"log directory: {log_dir}")
    log(f"rotate_only: {rotate_only}")
    log(f"compress_only: {compress_only}")
    
    start_time = datetime.now()
    
    # Generate batch_id for this cleanup run (used to organize archived files)
    # Format: YYYYMMDD-HHMMSS (e.g., 20260203-162136)
    batch_id = start_time.strftime('%Y%m%d-%H%M%S')
    log(f"batch_id: {batch_id}")
    
    # Get configuration
    cleanup_config = config.get('log_management', {}).get('cleanup', {})
    rotation_threshold_mb = cleanup_config.get('rotation_threshold_mb', 5)
    backup_count = cleanup_config.get('backup_count', 3)
    archive_retention_days = cleanup_config.get('archive_retention_days', 90)
    
    log(f"configuration:")
    log(f"  rotation threshold: {rotation_threshold_mb} MB")
    log(f"  backup count: {backup_count}")
    log(f"  compress rotated files: immediately")
    log(f"  archive retention: {archive_retention_days} days")
    
    # Get archive directory from config (with fallback to default)
    archive_dir_config = cleanup_config.get('archive_directory', None)
    
    if archive_dir_config:
        # Use configured archive directory (can be absolute or relative)
        archive_dir = Path(archive_dir_config)
        log(f"using configured archive directory: {archive_dir}")
    else:
        # Default: logs/archive subdirectory
        archive_dir = log_dir / 'archive'
        log(f"using default archive directory: {archive_dir}")
    
    # Ensure archive directory is absolute
    if not archive_dir.is_absolute():
        # If relative path, make it relative to home directory
        home_dir = Path(config['environment'][f"{config['environment']['current']}_home_dir"])
        archive_dir = home_dir / archive_dir
        log(f"converted relative path to absolute: {archive_dir}")
    
    stats = {
        'rotated': 0,
        'compressed': 0,
        'archived': 0,
        'deleted_archives': 0,
        'errors': 0
    }
    
    try:
        # Step 1: Rotate large files
        if not compress_only:
            log("")
            log("-" * 80)
            log("STEP 1: ROTATING LARGE FILES")
            log("-" * 80)
            
            for filepath in log_dir.glob('*.log'):
                if filepath.is_file():
                    size_mb = filepath.stat().st_size / (1024 * 1024)
                    if size_mb > rotation_threshold_mb:
                        try:
                            rotate_file(filepath, backup_count)
                            stats['rotated'] += 1
                        except Exception as e:
                            log(f"ERROR: failed to rotate {filepath.name}: {e}")
                            stats['errors'] += 1
            
            log(f"rotation complete: {stats['rotated']} files rotated")
        
        # Step 2: Compress old rotated files
        if not rotate_only:
            log("")
            log("-" * 80)
            log("STEP 2: COMPRESSING ROTATED FILES")
            log("-" * 80)
            
            # Compress ALL rotated files immediately (no waiting period)
            # Once a file is rotated, it won't change, so compress it right away
            for filepath in log_dir.glob('*.log.*'):
                if filepath.is_file() and not filepath.name.endswith('.zip'):
                    try:
                        compress_file(filepath)
                        stats['compressed'] += 1
                    except Exception as e:
                        log(f"ERROR: failed to compress {filepath.name}: {e}")
                        stats['errors'] += 1
            
            log(f"compression complete: {stats['compressed']} files compressed")
        
        # Step 3: Archive compressed files
        if not rotate_only:
            log("")
            log("-" * 80)
            log("STEP 3: ARCHIVING COMPRESSED FILES")
            log("-" * 80)
            
            for filepath in log_dir.glob('*.zip'):
                if filepath.is_file():
                    try:
                        archive_file(filepath, archive_dir, batch_id)
                        stats['archived'] += 1
                    except Exception as e:
                        log(f"ERROR: failed to archive {filepath.name}: {e}")
                        stats['errors'] += 1
            
            log(f"archiving complete: {stats['archived']} files archived")
        
        # Step 4: Delete old archives
        if not rotate_only:
            log("")
            log("-" * 80)
            log("STEP 4: DELETING OLD ARCHIVES")
            log("-" * 80)
            
            cleanup_old_archives(archive_dir, archive_retention_days)
        
        # Summary
        duration = (datetime.now() - start_time).total_seconds()
        
        log("")
        log("=" * 80)
        log("CLEANUP SUMMARY")
        log("=" * 80)
        log(f"Files rotated: {stats['rotated']}")
        log(f"Files compressed: {stats['compressed']}")
        log(f"Files archived: {stats['archived']}")
        log(f"Errors: {stats['errors']}")
        log(f"Duration: {duration:.1f} seconds")
        log("=" * 80)
        log("cleanup completed successfully")
        
        return stats
        
    except Exception as e:
        log(f"FATAL ERROR during cleanup: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")
        raise


def send_cleanup_summary_email(config: dict, stats: dict):
    """
    Send email summary of cleanup results.
    
    Args:
        config: Configuration dictionary
        stats: Statistics from cleanup run
    """
    log("sending cleanup summary email")
    
    try:
        if not config['environment']['broadcast']:
            log("broadcast disabled, skipping email")
            return
        
        current_env = config['environment']['current']
        python_call = config[f'{current_env}_python_call']['worker_python_call']
        recipient = config[f'{current_env}_email']['receiver']
        
        timestamp = datetime.now().strftime('%d-%b-%Y %H:%M:%S')
        
        email_body = f"""
        <html>
        <body>
        <h2>Maestro Log Cleanup Summary</h2>
        <p><strong>Timestamp:</strong> {timestamp}</p>
        <hr>
        <h3>Actions Taken:</h3>
        <ul>
            <li>Files rotated: {stats['rotated']}</li>
            <li>Files compressed: {stats['compressed']}</li>
            <li>Files archived: {stats['archived']}</li>
            <li>Errors: {stats['errors']}</li>
        </ul>
        
        {'<p style="color: red;"><strong>Note:</strong> Some errors occurred during cleanup. Check log_manager.log for details.</p>' if stats['errors'] > 0 else '<p style="color: green;">Cleanup completed successfully with no errors.</p>'}
        </body>
        </html>
        """
        
        email_body = python_utility.remove_non_breaking_space(email_body)
        
        import subprocess
        subprocess.run(
            [python_call, 'email_alert.py', '-email_to', recipient, '-message', email_body],
            check=False
        )
        
        log("cleanup summary email sent")
        
    except Exception as e:
        log(f"ERROR: failed to send cleanup summary email: {e}")
        log(f"Traceback:\n{traceback.format_exc()}")


def main():
    """
    Main entry point for log manager.
    
    Exit codes:
        0: Success
        1: Invalid arguments
        2: Report generation failed
        3: Cleanup failed
    """
    global Config, Current_Env
    
    parser = argparse.ArgumentParser(
        description='Maestro Log Management Worker',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Generate text report
  python log_manager.py --report
  
  # Generate JSON report (for Maestro)
  python log_manager.py --report --json
  
  # Generate detailed report
  python log_manager.py --report --verbose
  
  # Run cleanup
  python log_manager.py --cleanup
  
  # Run cleanup with verbose output
  python log_manager.py --cleanup --verbose
        """
    )
    
    # Mode selection (mutually exclusive)
    mode_group = parser.add_mutually_exclusive_group(required=True)
    mode_group.add_argument(
        '--report',
        action='store_true',
        help='Generate report on log directory status (no actions taken)'
    )
    mode_group.add_argument(
        '--cleanup',
        action='store_true',
        help='Run cleanup: rotate, compress, archive, delete old files'
    )
    
    # Output format for report mode
    parser.add_argument(
        '--json',
        action='store_true',
        help='Output report in JSON format (default: text)'
    )
    
    # Verbosity
    parser.add_argument(
        '--verbose',
        action='store_true',
        help='Show detailed progress and actions'
    )
    
    # Configuration
    parser.add_argument(
        '--config',
        type=str,
        default='maestro_config',
        help='Configuration file name (default: maestro_config)'
    )
    
    # Custom thresholds (override config)
    parser.add_argument(
        '--max-size',
        type=float,
        help='Rotation threshold in MB (overrides config)'
    )
    
    # Action filters for cleanup mode
    parser.add_argument(
        '--rotate-only',
        action='store_true',
        help='Only rotate files (skip compression/archiving)'
    )
    parser.add_argument(
        '--compress-only',
        action='store_true',
        help='Only compress files (skip rotation)'
    )
    
    args = parser.parse_args()
    
    # Validation
    if args.json and not args.report:
        print("ERROR: --json can only be used with --report")
        return 1
    
    if (args.rotate_only or args.compress_only) and not args.cleanup:
        print("ERROR: --rotate-only and --compress-only can only be used with --cleanup")
        return 1
    
    try:
        # Load configuration
        Config = python_utility.load_config(args.config)
        Current_Env = Config['environment']['current']
        
        # Get log directory
        home_dir = Config['environment'][f'{Current_Env}_home_dir']
        log_dir = Path(home_dir) / 'logs'
        
        # Override rotation threshold if specified
        if args.max_size:
            if 'log_management' not in Config:
                Config['log_management'] = {}
            if 'cleanup' not in Config['log_management']:
                Config['log_management']['cleanup'] = {}
            Config['log_management']['cleanup']['rotation_threshold_mb'] = args.max_size
        
        # Execute requested mode
        if args.report:
            output_format = 'json' if args.json else 'text'
            report = generate_report(log_dir, Config, output_format, args.verbose)
            print(report)
            return 0
        
        elif args.cleanup:
            stats = run_cleanup(log_dir, Config, args.verbose, args.rotate_only, args.compress_only)
            
            # Send summary email
            if Config.get('log_management', {}).get('cleanup', {}).get('email_summary', True):
                send_cleanup_summary_email(Config, stats)
            
            return 0
        
    except FileNotFoundError as e:
        print(f"ERROR: {e}")
        return 1
        
    except Exception as e:
        print(f"ERROR: {e}")
        print(f"Traceback:\n{traceback.format_exc()}")
        return 3


if __name__ == '__main__':
    sys.exit(main())
