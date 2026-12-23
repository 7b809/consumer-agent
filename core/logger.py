"""Logger following the supplied line-count rotation and text mirror pattern."""
import logging,os
from pathlib import Path
ROOT=Path(__file__).resolve().parent.parent
LOGS=ROOT/"logs"; TEXT=ROOT/"logs_text"
PROJECT=os.getenv("PROJECT_LOG_NAME","agent_c1")
MAX=int(os.getenv("PER_MODULE_MAX_LINES","1000")); BACKUPS=int(os.getenv("PER_MODULE_BACKUP_COUNT","3"))
COMBINED_MAX=int(os.getenv("COMBINED_MAX_LINES","50000")); COMBINED_BACKUPS=int(os.getenv("COMBINED_BACKUP_COUNT","10"))
QUIET=os.getenv("V5_QUIET_LOGS","false").lower() in {"1","true","yes","on"}
_shared=None
class QuietFilter(logging.Filter):
 def filter(self,r): return not(QUIET and r.levelno<logging.WARNING and r.name!="main")
class LineCountRotatingHandler(logging.FileHandler):
 def __init__(self,path,maxLines=1000,backupCount=3):
  super().__init__(path,mode="a",encoding="utf-8"); self.maxLines=maxLines; self.backupCount=backupCount
  try:
   with open(self.baseFilename,encoding="utf-8",errors="ignore") as f:self.line_count=sum(1 for _ in f)
  except OSError:self.line_count=0
 def emit(self,record):
  try:
   n=self.format(record).count("\n")+1
   if self.line_count and self.line_count+n>self.maxLines:self.doRollover()
   super().emit(record); self.line_count+=n
  except Exception:self.handleError(record)
 def doRollover(self):
  if self.stream:self.stream.close(); self.stream=None
  for i in range(self.backupCount-1,0,-1):
   a=f"{self.baseFilename}.{i}"; b=f"{self.baseFilename}.{i+1}"
   if os.path.exists(a):
    if os.path.exists(b):os.remove(b)
    os.replace(a,b)
  first=self.baseFilename+".1"
  if os.path.exists(first):os.remove(first)
  if os.path.exists(self.baseFilename):os.replace(self.baseFilename,first)
  self.stream=self._open(); self.line_count=0
class PlainTextHandler(logging.FileHandler):
 def __init__(self,path):super().__init__(path,mode="a",encoding="utf-8")
def get_logger(filename,log_level=logging.DEBUG):
 global _shared
 LOGS.mkdir(exist_ok=True); TEXT.mkdir(exist_ok=True); name=Path(filename).stem
 log=logging.getLogger(name); log.setLevel(log_level); log.propagate=False
 if log.handlers:return log
 fmt=logging.Formatter("%(asctime)s [%(levelname)s] [%(name)s] [%(filename)s:%(lineno)d] [%(funcName)s]: %(message)s",datefmt="%Y-%m-%d %H:%M:%S")
 hs=[logging.StreamHandler(),LineCountRotatingHandler(LOGS/f"{name}.log",MAX,BACKUPS),PlainTextHandler(TEXT/f"{name}.txt")]
 if os.name!="nt":
  if _shared is None:_shared=(LineCountRotatingHandler(LOGS/f"{PROJECT}.log",COMBINED_MAX,COMBINED_BACKUPS),PlainTextHandler(TEXT/f"{PROJECT}.txt"))
  hs.extend(_shared)
 for h in hs:h.addFilter(QuietFilter());h.setLevel(log_level);h.setFormatter(fmt);log.addHandler(h)
 return log
