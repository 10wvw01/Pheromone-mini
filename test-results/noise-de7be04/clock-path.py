"""Check glibc dispatch on this x86-64 host, independently of timed runs."""
import ctypes as c
import struct, subprocess
lib=c.CDLL('libc.so.6')
vdso=c.CDLL('linux-vdso.so.1')
def addr(fn):
    return c.cast(fn,c.c_void_p).value
p=addr(lib.clock_gettime)
code=c.string_at(p,29)
print('glibc clock_gettime prefix',code.hex())
# endbr64; mov disp32(%rip),%rax; mov disp32(%rax),%rax; test; je; push; mov; call *%rax
if code[:7]!=bytes.fromhex('f30f1efa488b05') or code[11:14]!=bytes.fromhex('488b80') or code[18:]!=bytes.fromhex('4885c07411554889e5ffd0'):
    raise SystemExit('different glibc, inspect objdump manually')
ptr=c.c_void_p.from_address(p+11+struct.unpack_from('<i',code,7)[0]).value
target=c.c_void_p.from_address(ptr+struct.unpack_from('<i',code,14)[0]).value
symbol=addr(vdso.__vdso_clock_gettime)
print('glibc target',hex(target),'__vdso_clock_gettime',hex(symbol),flush=True)
assert target==symbol
subprocess.run(['objdump','-d','--disassemble=__clock_gettime','/lib/x86_64-linux-gnu/libc.so.6'],check=True)
