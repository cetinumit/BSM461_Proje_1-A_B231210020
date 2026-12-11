"""Z10: Spark'ın küçültülmüş CSV sonuçlarından iki rapor grafiği üretir.
Repo kökünden: python analiz/k3/grafikleri_uret.py
Bağımlılık: matplotlib. S3/Docker/Git/ölçüm CSV'sine yazmaz.
"""
from pathlib import Path
import argparse
import csv
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter


def tr(n):
    return f'{n:,.0f}'.replace(',', '.')


def oku(dizin, ad):
    with (dizin / ad).open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--girdi', type=Path, default=Path(__file__).resolve().parents[1])
    ap.add_argument('--cikti', type=Path, default=Path(__file__).resolve().parent / 'grafikler')
    a = ap.parse_args()
    saat = sorted(oku(a.girdi, 'sonuc_saatlik.csv'), key=lambda r: int(r['saat_tr']))
    yol = sorted(oku(a.girdi, 'sonuc_5xx_yol.csv'), key=lambda r: (-int(r['hata_5xx']), r['yol_kalibi']))
    if [int(r['saat_tr']) for r in saat] != list(range(24)):
        raise ValueError('Saatlik sonuçta 0–23 saatleri birer kez bulunmalı.')
    if len({r['yol_kalibi'] for r in yol}) != len(yol):
        raise ValueError('Yol sonuçlarında tekrar eden kalıp var.')
    for r in saat + yol:
        if not 0 <= int(r['hata_5xx']) <= int(r['istek']):
            raise ValueError('Geçersiz istek/hata sayısı.')
    for k in ('istek', 'hata_5xx'):
        if sum(int(r[k]) for r in saat) != sum(int(r[k]) for r in yol):
            raise ValueError(f'İki sonuç toplamı farklı: {k}')
    a.cikti.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':11,'axes.spines.top':False,'axes.spines.right':False})
    fmt = FuncFormatter(lambda n, _: tr(n))
    x = [int(r['saat_tr']) for r in saat]; y = [int(r['istek']) for r in saat]; ix = max(range(len(y)), key=y.__getitem__)
    fig, ax = plt.subplots(figsize=(9,4.2), layout='constrained')
    ax.plot(x,y,marker='o',linewidth=2,markersize=4)
    ax.set(title='Günün saatlerine göre trafik',xlabel='Saat (Türkiye saati, UTC+3)',ylabel='Toplam istek sayısı',xticks=range(0,24,2),ylim=(0,max(y)*1.18))
    ax.yaxis.set_major_formatter(fmt);ax.grid(axis='y',alpha=.23)
    ax.annotate(f'{x[ix]:02d}.00 · {tr(y[ix])}',(x[ix],y[ix]),xytext=(-10,13),textcoords='offset points',ha='right',fontweight='bold')
    ax.text(.01,.97,'Kaynak: sonuc_saatlik.csv · 14 UTC gün, saat bazında toplam',transform=ax.transAxes,va='top',fontsize=9)
    fig.savefig(a.cikti/'saatlik_trafik.png',dpi=220);plt.close(fig)
    top=yol[:10]; labels=[r['yol_kalibi'] for r in reversed(top)]; vals=[int(r['hata_5xx']) for r in reversed(top)]
    fig,ax=plt.subplots(figsize=(9,5),layout='constrained')
    bars=ax.barh(labels,vals);ax.set(title='En çok 5xx üreten 10 yol kalıbı',xlabel='5xx hata sayısı',xlim=(0,max(vals)*1.23));ax.xaxis.set_major_formatter(fmt);ax.grid(axis='x',alpha=.2);ax.set_axisbelow(True)
    ax.bar_label(bars,labels=[tr(v) for v in vals],padding=4,fontsize=10)
    fig.savefig(a.cikti/'5xx_yollar.png',dpi=220);plt.close(fig)
    print(f'İstek toplamı: {tr(sum(y))}; 5xx toplamı: {tr(sum(int(r["hata_5xx"]) for r in yol))}')
    print(f'En yoğun saat: {x[ix]:02d}.00, {tr(y[ix])}; en çok hata: {top[0]["yol_kalibi"]}, {tr(int(top[0]["hata_5xx"]))}')

if __name__ == '__main__':
    main()
