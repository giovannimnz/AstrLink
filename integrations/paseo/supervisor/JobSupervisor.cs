using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Win32.SafeHandles;

// This prototype supervises only CreateProcess descendants that remain in its
// job. It is not a security boundary against WMI or other external brokers.
internal static class Program
{
    const uint CREATE_SUSPENDED = 0x4, CREATE_NO_WINDOW = 0x08000000, EXTENDED_STARTUPINFO_PRESENT = 0x00080000;
    const uint STARTF_USESTDHANDLES = 0x100, DUPLICATE_SAME_ACCESS = 2, HANDLE_FLAG_INHERIT = 1;
    const uint JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000, WAIT_OBJECT_0 = 0;
    const long PROC_THREAD_ATTRIBUTE_HANDLE_LIST = 0x00020002, PROC_THREAD_ATTRIBUTE_JOB_LIST = 0x0002000D;
    static readonly IntPtr InvalidHandle = new IntPtr(-1);
    [StructLayout(LayoutKind.Sequential)] struct SECURITY_ATTRIBUTES { public int Length; public IntPtr Descriptor; public int Inherit; }
    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)] struct STARTUPINFO
    {
        public int cb; public string reserved, desktop, title; public int x,y,xSize,ySize,xChars,yChars,fill; public uint flags; public short show, reserved2; public IntPtr reserved3, stdin, stdout, stderr;
    }
    [StructLayout(LayoutKind.Sequential)] struct STARTUPINFOEX { public STARTUPINFO startup; public IntPtr attributes; }
    [StructLayout(LayoutKind.Sequential)] struct PROCESS_INFORMATION { public IntPtr process, thread; public uint pid, tid; }
    [StructLayout(LayoutKind.Sequential)] struct BASIC_LIMIT { public long perProcess, perJob; public uint flags; public UIntPtr minWorking, maxWorking; public uint activeLimit; public UIntPtr affinity; public uint priority, scheduling; }
    [StructLayout(LayoutKind.Sequential)] struct IO_COUNTERS { public ulong readOps,writeOps,otherOps,readBytes,writeBytes,otherBytes; }
    [StructLayout(LayoutKind.Sequential)] struct EXTENDED_LIMIT { public BASIC_LIMIT basic; public IO_COUNTERS io; public UIntPtr processMemory,jobMemory,peakProcess,peakJob; }
    [StructLayout(LayoutKind.Sequential)] struct ACCOUNTING { public long totalUser,totalKernel,periodUser,periodKernel; public uint pageFaults,totalProcesses,activeProcesses,terminatedProcesses; }
    [DllImport("kernel32.dll", SetLastError=true, CharSet=CharSet.Unicode)] static extern IntPtr CreateJobObject(IntPtr attributes,string name);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool SetInformationJobObject(IntPtr job,int cls,ref EXTENDED_LIMIT data,int size);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool QueryInformationJobObject(IntPtr job,int cls,ref ACCOUNTING data,int size,IntPtr returned);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool QueryInformationJobObject(IntPtr job,int cls,IntPtr data,int size,IntPtr returned);
    [DllImport("kernel32.dll", SetLastError=true)] static extern IntPtr OpenProcess(uint access,bool inherit,uint pid);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool IsProcessInJob(IntPtr process,IntPtr job,out bool member);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool TerminateJobObject(IntPtr job,uint code);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool CreatePipe(out IntPtr read,out IntPtr write,ref SECURITY_ATTRIBUTES attributes,int size);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool WriteFile(SafeFileHandle file,byte[] data,int length,out int written,IntPtr overlapped);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool SetHandleInformation(IntPtr handle,uint mask,uint flags);
    [DllImport("kernel32.dll", SetLastError=true)] static extern IntPtr GetStdHandle(int id);
    [DllImport("kernel32.dll")] static extern IntPtr GetCurrentProcess();
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool DuplicateHandle(IntPtr srcProcess,IntPtr src,IntPtr dstProcess,out IntPtr dst,uint access,bool inherit,uint options);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool InitializeProcThreadAttributeList(IntPtr list,int count,int flags,ref IntPtr size);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool UpdateProcThreadAttribute(IntPtr list,uint flags,IntPtr attribute,IntPtr value,IntPtr size,IntPtr previous,IntPtr returned);
    [DllImport("kernel32.dll")] static extern void DeleteProcThreadAttributeList(IntPtr list);
    [DllImport("kernel32.dll", SetLastError=true,CharSet=CharSet.Unicode)] static extern bool CreateProcess(string app,StringBuilder command,IntPtr processAttrs,IntPtr threadAttrs,bool inherit,uint flags,IntPtr environment,string cwd,ref STARTUPINFOEX startup,out PROCESS_INFORMATION process);
    [DllImport("kernel32.dll", SetLastError=true)] static extern uint ResumeThread(IntPtr thread);
    [DllImport("kernel32.dll", SetLastError=true)] static extern uint WaitForSingleObject(IntPtr handle,uint milliseconds);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool CloseHandle(IntPtr handle);
    static void Check(bool value,string operation) { if(!value) throw new Win32Exception(Marshal.GetLastWin32Error(),operation); }
    static void Close(ref IntPtr h) { if(h!=IntPtr.Zero && h!=InvalidHandle) CloseHandle(h); h=IntPtr.Zero; }
    static string Quote(string value)
    {
        var b=new StringBuilder("\""); int slashes=0;
        foreach(char c in value) { if(c=='\\') { slashes++; continue; } if(c=='\"') { b.Append('\\',slashes*2+1); b.Append(c); slashes=0; continue; } b.Append('\\',slashes); slashes=0; b.Append(c); }
        b.Append('\\',slashes*2); return b.Append('"').ToString();
    }
    // Path.IsPathRooted also accepts "C:tool.exe" and "\tool.exe". A supervisor
    // must never resolve its executable relative to a drive's working directory.
    static bool IsAbsolute(string path)
    {
        if (String.IsNullOrEmpty(path)) return false;
        string root = Path.GetPathRoot(path);
        return root.Length >= 3 && (root.StartsWith(@"\\", StringComparison.Ordinal)
            || (root[1] == ':' && (root[2] == '\\' || root[2] == '/')));
    }

    static ACCOUNTING Counts(IntPtr job)
    {
        var counts = new ACCOUNTING();
        Check(QueryInformationJobObject(job, 1, ref counts, Marshal.SizeOf(typeof(ACCOUNTING)), IntPtr.Zero), "Job accounting");
        return counts;
    }

    // Pin each live member before termination. Accounting alone is not a
    // wait on the process objects, and PIDs may be reused after exit.
    static void PinMembers(IntPtr job, PROCESS_INFORMATION primary, uint active, List<IntPtr> members)
    {
        const uint SYNCHRONIZE = 0x100000, PROCESS_QUERY_LIMITED_INFORMATION = 0x1000;
        const int JobObjectBasicProcessIdList = 3;
        int size = checked(8 + Math.Max(1, (int)active) * IntPtr.Size);
        IntPtr buffer = Marshal.AllocHGlobal(size);
        try {
            Check(QueryInformationJobObject(job, JobObjectBasicProcessIdList, buffer, size, IntPtr.Zero), "Job process list");
            int assigned = Marshal.ReadInt32(buffer, 0);
            int listed = Marshal.ReadInt32(buffer, 4);
            if (listed != assigned || listed != active)
                throw new InvalidOperationException("Incomplete job process list");
            var seen = new HashSet<uint>();
            for (int i = 0; i < listed; i++) {
                uint pid = checked((uint)Marshal.ReadIntPtr(buffer, 8 + i * IntPtr.Size).ToInt64());
                if (!seen.Add(pid)) throw new InvalidOperationException("Duplicate job member");
                if (pid == primary.pid) continue; // CreateProcess already owns this handle.
                IntPtr process = OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, false, pid);
                if (process == IntPtr.Zero) throw new Win32Exception(Marshal.GetLastWin32Error(), "Open job member");
                members.Add(process);
                bool member;
                Check(IsProcessInJob(process, job, out member), "IsProcessInJob");
                if (!member) throw new InvalidOperationException("Job member changed");
            }
            if (!seen.Contains(primary.pid)) throw new InvalidOperationException("Primary no longer active");
        } finally { Marshal.FreeHGlobal(buffer); }
    }

    static void WaitForExit(IntPtr process, Stopwatch elapsed)
    {
        uint remaining = (uint)Math.Max(0L, 5000L - elapsed.ElapsedMilliseconds);
        uint result = WaitForSingleObject(process, remaining);
        if (result == 0xffffffff) throw new Win32Exception(Marshal.GetLastWin32Error(), "Wait for job member");
        if (result != WAIT_OBJECT_0) throw new TimeoutException("Job member exit not confirmed");
    }

    static void StopJob(IntPtr job, PROCESS_INFORMATION primary, bool cleanEof)
    {
        var elapsed = Stopwatch.StartNew();
        var members = new List<IntPtr>();
        try {
            var before = Counts(job);
            if (cleanEof) PinMembers(job, primary, before.activeProcesses, members);
            Check(TerminateJobObject(job, 1), "TerminateJobObject");
            WaitForExit(primary.process, elapsed);
            foreach (IntPtr process in members) WaitForExit(process, elapsed);
            var after = Counts(job);
            // Reject even a short-lived process added after the snapshot.
            if (after.activeProcesses != 0 || before.totalProcesses != after.totalProcesses)
                throw new InvalidOperationException("Job membership changed during shutdown");
        } finally {
            foreach (IntPtr process in members) CloseHandle(process);
        }
    }

    // Only success on the supervisor's process handle certifies teardown.
    // Both output streams are shared with the child and cannot carry a receipt.
    static int Main(string[] args)
    {
        IntPtr job=IntPtr.Zero, read=IntPtr.Zero, write=IntPtr.Zero, stdout=IntPtr.Zero, stderr=IntPtr.Zero, list=IntPtr.Zero, handles=IntPtr.Zero, jobs=IntPtr.Zero;
        PROCESS_INFORMATION pi=new PROCESS_INFORMATION(); bool initialized=false, started=false;
        SafeFileHandle writer = null;
        try {
            if(args.Length<1 || !IsAbsolute(args[0])) { Console.Error.WriteLine("SUPERVISOR_ERROR invalid executable"); return 2; }
            job=CreateJobObject(IntPtr.Zero,null); if(job==IntPtr.Zero) throw new Win32Exception(Marshal.GetLastWin32Error(),"CreateJobObject");
            var limits=new EXTENDED_LIMIT(); limits.basic.flags=JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            Check(SetInformationJobObject(job,9,ref limits,Marshal.SizeOf(typeof(EXTENDED_LIMIT))),"SetInformationJobObject");
            var sa=new SECURITY_ATTRIBUTES { Length=Marshal.SizeOf(typeof(SECURITY_ATTRIBUTES)), Inherit=1 };
            Check(CreatePipe(out read,out write,ref sa,0),"CreatePipe"); Check(SetHandleInformation(write,HANDLE_FLAG_INHERIT,0),"SetHandleInformation");
            var current=GetCurrentProcess();
            Check(DuplicateHandle(current,GetStdHandle(-11),current,out stdout,0,true,DUPLICATE_SAME_ACCESS),"Duplicate stdout");
            Check(DuplicateHandle(current,GetStdHandle(-12),current,out stderr,0,true,DUPLICATE_SAME_ACCESS),"Duplicate stderr");
            IntPtr bytes=IntPtr.Zero; InitializeProcThreadAttributeList(IntPtr.Zero,2,0,ref bytes); if(bytes==IntPtr.Zero) throw new Win32Exception(Marshal.GetLastWin32Error(),"Attribute size");
            list=Marshal.AllocHGlobal(bytes); Check(InitializeProcThreadAttributeList(list,2,0,ref bytes),"Attribute list"); initialized=true;
            handles=Marshal.AllocHGlobal(IntPtr.Size*3); Marshal.WriteIntPtr(handles,0,read); Marshal.WriteIntPtr(handles,IntPtr.Size,stdout); Marshal.WriteIntPtr(handles,IntPtr.Size*2,stderr);
            jobs=Marshal.AllocHGlobal(IntPtr.Size); Marshal.WriteIntPtr(jobs,job);
            Check(UpdateProcThreadAttribute(list,0,new IntPtr(PROC_THREAD_ATTRIBUTE_HANDLE_LIST),handles,new IntPtr(IntPtr.Size*3),IntPtr.Zero,IntPtr.Zero),"Handle list");
            Check(UpdateProcThreadAttribute(list,0,new IntPtr(PROC_THREAD_ATTRIBUTE_JOB_LIST),jobs,new IntPtr(IntPtr.Size),IntPtr.Zero,IntPtr.Zero),"Job list");
            var start=new STARTUPINFOEX(); start.startup.cb=Marshal.SizeOf(typeof(STARTUPINFOEX)); start.startup.flags=STARTF_USESTDHANDLES; start.startup.stdin=read; start.startup.stdout=stdout; start.startup.stderr=stderr; start.attributes=list;
            var command=new StringBuilder(); foreach(var arg in args) { if(command.Length>0) command.Append(' '); command.Append(Quote(arg)); }
            Check(CreateProcess(args[0],command,IntPtr.Zero,IntPtr.Zero,true,CREATE_SUSPENDED|CREATE_NO_WINDOW|EXTENDED_STARTUPINFO_PRESENT,IntPtr.Zero,Environment.CurrentDirectory,ref start,out pi),"CreateProcess");
            Close(ref read); Close(ref stdout); Close(ref stderr);
            if(ResumeThread(pi.thread)==0xffffffff) throw new Win32Exception(Marshal.GetLastWin32Error(),"ResumeThread"); started=true;
            var inputFinished=new ManualResetEvent(false);
            string inputFailure = "stdin read failed";
            // SafeHandle keeps the pipe valid through an in-flight WriteFile,
            // even if the primary exits and the main thread starts cleanup.
            writer = new SafeFileHandle(write, true);
            write = IntPtr.Zero;
            var inputThread=new Thread(() => {
                try {
                    var input = Console.OpenStandardInput();
                    if (input == Stream.Null) return;
                    var buffer = new byte[4096];
                    int count;
                    while ((count = input.Read(buffer, 0, buffer.Length)) > 0) {
                        // Framework FileStream can swallow a disconnected pipe on
                        // write. Never turn a failed or partial RPC write into EOF.
                        int written;
                        if (!WriteFile(writer, buffer, count, out written, IntPtr.Zero) || written != count) {
                            inputFailure = "stdin write failed";
                            return;
                        }
                    }
                    inputFailure = null;
                } catch (Exception) {
                    inputFailure = "stdin forwarding failed";
                } finally {
                    inputFinished.Set();
                }
            });
            inputThread.IsBackground=true; inputThread.Start();
            // Keep the pipe open until stop is classified. If the primary exits
            // while the background reader is waiting for host input, do not join it.
            string failure;
            while (true) {
                bool finished = inputFinished.WaitOne(20);
                uint result = WaitForSingleObject(pi.process, 0);
                if (result == 0xffffffff) throw new Win32Exception(Marshal.GetLastWin32Error(), "WaitForSingleObject");
                if (result == WAIT_OBJECT_0) {
                    failure = "child exited";
                    break;
                }
                if (finished) {
                    failure = inputFailure;
                    break;
                }
            }
            StopJob(job, pi, failure == null);
            if (failure != null) { Console.Error.WriteLine("SUPERVISOR_ERROR " + failure); return 1; }
            return 0;
        } catch(Exception e) { Console.Error.WriteLine("SUPERVISOR_ERROR " + e.GetType().Name + " " + e.Message); return 1; }
        finally {
            // If the helper fails before resume, closing the job kills the still suspended child.
            if(!started && pi.process!=IntPtr.Zero && job!=IntPtr.Zero) TerminateJobObject(job,1);
            if (writer != null) writer.Dispose();
            Close(ref pi.thread); Close(ref pi.process); Close(ref read); Close(ref write); Close(ref stdout); Close(ref stderr);
            if(initialized) DeleteProcThreadAttributeList(list); if(list!=IntPtr.Zero) Marshal.FreeHGlobal(list);
            if(handles!=IntPtr.Zero) Marshal.FreeHGlobal(handles); if(jobs!=IntPtr.Zero) Marshal.FreeHGlobal(jobs); Close(ref job);
        }
    }
}
