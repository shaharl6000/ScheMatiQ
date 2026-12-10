"""Scores the control embeddings of esm_protein_control.py against the NES in its protein.

    python backend/scripts/nes_dataset/score_control.py <predictor table CSV> [model short name]
"""
import sys, numpy as np, pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
sys.stdout.reconfigure(encoding="utf-8")
D=sys.argv[1][:-4] if sys.argv[1].endswith(".csv") else sys.argv[1]
M=sys.argv[2] if len(sys.argv)>2 else "esm2_t6_8M_UR50D"
df=pd.read_csv(D+".csv",dtype=str).fillna(""); d=df[df.use_for_training=="True"].reset_index(drop=True)
y=(d.label=="1").astype(int).values; groups=d.split_group.values
z=np.load(f"{D}_esmcontrol_{M}.npz"); e=np.load(f"{D}_esm_{M}.npz")
has=~np.isnan(z["whole"]).any(1); y=y[has]; groups=groups[has]
CS=[0.001,0.01,0.1,1.0]
def fit_best(X,yy,gg,seed):
    best,bc=-1,CS[0]
    for c in CS:
        p=np.zeros(len(yy))
        for tr,te in StratifiedGroupKFold(3,shuffle=True,random_state=seed).split(X,yy,gg):
            p[te]=make_pipeline(StandardScaler(),LogisticRegression(C=c,max_iter=3000)).fit(X[tr],yy[tr]).predict_proba(X[te])[:,1]
        a=roc_auc_score(yy,p)
        if a>best: best,bc=a,c
    return make_pipeline(StandardScaler(),LogisticRegression(C=bc,max_iter=3000)).fit(X,yy)
def score(X):
    r=[]
    for seed in range(5):
        p=np.zeros(len(y))
        for tr,te in StratifiedGroupKFold(5,shuffle=True,random_state=seed).split(X,y,groups):
            p[te]=fit_best(X[tr],y[tr],groups[tr],seed).predict_proba(X[te])[:,1]
        r.append(roc_auc_score(y,p))
    return np.mean(r),np.std(r)
print(f"rows with a sequence: {has.sum()}")
for name,X in [("NES in its protein",e["ctx"][has]),("whole protein (no NES position)",z["whole"][has]),("random stretch, same protein",z["decoy"][has]),("NES alone",e["pep"][has])]:
    m,s=score(X); print(f"{name:34s} {m:.3f} ± {s:.3f}")
