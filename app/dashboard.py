from pathlib import Path
import altair as alt
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Airbnb · Qualité-prix", layout="wide")

DOSSIER = Path(__file__).resolve().parent.parent / "output" / "airbnb" / "resultats"

# ---------- Données exportées par Spark (03_analyse.py) ----------
# Les tables sont déjà calculées au bon niveau : Streamlit filtre et affiche,
# il ne recalcule aucune médiane (une médiane ne se recombine pas)
par_ville = pd.read_csv(DOSSIER / "par_ville.csv")
ville_type = pd.read_csv(DOSSIER / "ville_type.csv")
quartiers = pd.read_csv(DOSSIER / "quartiers.csv")
avis_annee = pd.read_csv(DOSSIER / "avis_annee.csv")
# Taux du dollar vers la devise d'affichage (même date que taux_change.csv)
devises = pd.read_csv(Path(__file__).resolve().parent.parent / "devises.csv").set_index("devise")
# Pour l'option « Locale » : le taux de chaque ville vers le dollar (celui de Spark)
taux_ville = pd.read_csv(Path(__file__).resolve().parent.parent / "taux_change.csv").set_index("city")["taux_usd"]
SYMB_LOCAL = {"Paris": "€", "Rome": "€", "New York": "$", "Sydney": "A$",
              "Rio de Janeiro": "R$", "Istanbul": "₺", "Mexico City": "MX$",
              "Bangkok": "฿", "Cape Town": "R", "Hong Kong": "HK$"}

TYPES_FR = {"Entire place": "Logement entier", "Private room": "Chambre privée",
            "Hotel room": "Chambre d'hôtel", "Shared room": "Chambre partagée"}
VILLES_FR = {"Paris": "Paris", "New York": "New York", "Sydney": "Sydney",
             "Rome": "Rome", "Rio de Janeiro": "Rio de Janeiro",
             "Istanbul": "Istanbul", "Mexico City": "Mexico",
             "Bangkok": "Bangkok", "Cape Town": "Le Cap", "Hong Kong": "Hong Kong"}
PAYS = {"Paris": "France", "New York": "États-Unis", "Sydney": "Australie",
        "Rome": "Italie", "Rio de Janeiro": "Brésil", "Istanbul": "Turquie",
        "Mexico City": "Mexique", "Bangkok": "Thaïlande", "Cape Town": "Afrique du Sud",
        "Hong Kong": "Chine"}
COORD = {"Paris": (48.8566, 2.3522), "New York": (40.7128, -74.0060),
         "Sydney": (-33.8688, 151.2093), "Rome": (41.9028, 12.4964),
         "Rio de Janeiro": (-22.9068, -43.1729), "Istanbul": (41.0082, 28.9784),
         "Mexico City": (19.4326, -99.1332), "Bangkok": (13.7563, 100.5018),
         "Cape Town": (-33.9249, 18.4241), "Hong Kong": (22.3193, 114.1694)}
BLEU = "#1B2A4A"   # bleu marine
DOUX = "#C9A66B"   # sable doux (accent)

CLAIR = "#A9BCDB"   # bleu clair, début des dégradés


def degrade(n):
    """n couleurs du bleu marine (meilleur) au bleu clair."""
    a = [int(BLEU[i:i + 2], 16) for i in (1, 3, 5)]
    b = [int(CLAIR[i:i + 2], 16) for i in (1, 3, 5)]
    return ["#%02x%02x%02x" % tuple(round(a[j] + (b[j] - a[j]) * k / max(n - 1, 1))
                                    for j in range(3)) for k in range(n)]


for df in (ville_type, quartiers):
    df["type_fr"] = df["room_type"].map(TYPES_FR)


def fr(n, d=0):
    return f"{n:,.{d}f}".replace(",", " ").replace(".", ",")


def grand(chart):
    return (chart.configure(font="Times New Roman")
                 .configure_axis(labelFontSize=16, titleFontSize=17, labelLimit=250)
                 .configure_legend(labelFontSize=16))


# ---------- Style : clair, sobre, gros textes ----------
st.markdown("""
<style>
html, body, p, div, span, label, input, button, li,
h1, h2, h3, h4, [class*="st-"] {font-family: "Times New Roman", Times, serif !important;}
[data-testid="stIconMaterial"], .material-symbols-rounded {font-family: "Material Symbols Rounded" !important;}
.block-container {padding-top: 3.5rem;}
[data-testid="stWidgetLabel"] p {font-size: 1.1rem !important; font-weight: 600;}
[data-testid="stSelectbox"] input {font-size: 1.1rem !important;}
[data-testid="stSelectbox"] [role="group"] {min-height: 2.7rem;}
[role="listbox"] * {font-size: 1.1rem !important;}
[data-testid="stButtonGroup"] p {font-size: 1.15rem !important;}
.titre {font-size: 2.7rem; font-weight: 800; color: #1B2A4A; text-align: center; letter-spacing: .5px;}
.trait {width: 90px; height: 4px; background: #C9A66B; border-radius: 4px; margin: .5rem auto .6rem auto;}
.volume {font-size: 1.15rem; color: #666; margin-bottom: 1rem; text-align: center;}
.question {font-size: 1.6rem; font-weight: 700; color: #1A1A1A; margin: .4rem 0 .2rem 0;}
.sous {font-size: 1.2rem; font-weight: 700; color: #1A1A1A; margin-bottom: .4rem;}
.aide {font-size: 1.05rem; color: #666; margin-bottom: .4rem;}
.kpi {background: linear-gradient(135deg, #F4F6FA, #FBF7EF); border: 1px solid #E3E7ED; padding: 14px 20px !important;
      border-radius: 14px; overflow: hidden;
      padding: 18px 22px; box-shadow: 0 2px 8px rgba(0,0,0,.05);}
.kpi .v {font-size: 1.9rem; font-weight: 800; color: #1A1A1A; line-height: 1.15;}
.kpi .l {font-size: 1rem; color: #555;}
.bande {height: 6px; border-radius: 14px 14px 0 0; margin: -16px -18px 12px -18px;
         background: linear-gradient(90deg, #1B2A4A, #5B7BB0, #C9A66B);}
.kpi .bande {margin: -14px -20px 10px -20px;}
.carte {background: #FFFFFF; border: 1px solid #E3E7ED; border-radius: 14px; overflow: hidden;
        padding: 16px 18px; margin-bottom: 14px; box-shadow: 0 2px 8px rgba(0,0,0,.05);}
.carte .rang {font-size: 1rem; font-weight: 800; color: #A07B3B;}
.carte .nom {font-size: 1.45rem; font-weight: 800; color: #1A1A1A; margin-top: 2px;}
.carte .pays {font-size: 1rem; color: #666;}
.carte .indice {font-size: 2.1rem; font-weight: 800; color: #1B2A4A; margin-top: 6px; line-height: 1.1;}
.carte .lib {font-size: .95rem; color: #1B2A4A; margin-bottom: 6px;}
.carte .det {font-size: 1.05rem; color: #333;}
.st-key-devise {width: 100% !important; display: flex !important; justify-content: center !important;}
.st-key-devise > div {width: fit-content !important; margin: 0 auto !important;}
[data-testid="stTopNav"] {position: absolute; left: 50%; transform: translateX(-50%);}
[data-testid="stTopNavLink"] span, [data-testid="stTopNavLink"] p {font-size: 1.35rem !important; font-weight: 700;}
</style>
""", unsafe_allow_html=True)


def titre_section(question, aide=""):
    st.markdown(f'<div class="question">{question}</div>', unsafe_allow_html=True)
    if aide:
        st.markdown(f'<div class="aide">{aide}</div>', unsafe_allow_html=True)


def kpi(col, valeur, libelle):
    col.markdown(f'<div class="kpi"><div class="bande"></div><div class="v">{valeur}</div>'
                 f'<div class="l">{libelle}</div></div>', unsafe_allow_html=True)


def carte(col, rang, nom, sous_titre, indice, montant, note, ville):
    col.markdown(f'<div class="carte"><div class="bande"></div><div class="rang">#{rang}</div>'
                 f'<div class="nom">{nom}</div><div class="pays">{sous_titre}</div>'
                 f'<div class="indice">{fr(indice, 2)}</div>'
                 f'<div class="lib">indice qualité-prix</div>'
                 f'<div class="det">{prix(montant, ville)} / personne<br>note {fr(note, 1)} / 100</div>'
                 f'</div>', unsafe_allow_html=True)


st.markdown('<div class="titre">Airbnb · Le meilleur rapport qualité-prix</div>'
            '<div class="trait"></div>', unsafe_allow_html=True)

devise = st.segmented_control("Devise", list(devises.index) + ["Locale"],
                              default="Dollar", label_visibility="collapsed",
                              key="devise") or "Dollar"


def prix(x, ville):
    # Les prix sont calculés en dollars par Spark ; on ne change que l'affichage.
    # L'indice qualité-prix reste calculé en dollars, le classement ne change pas.
    if devise == "Locale":
        return f"{fr(x / taux_ville[ville], 2)} {SYMB_LOCAL[ville]}"
    return f"{fr(x * devises.loc[devise, 'taux_depuis_usd'], 2)} {devises.loc[devise, 'symbole']}"




# ======================= PAGE VILLES =======================
def page_villes():
    titre_section("Classement des villes")
    choix = st.segmented_control("Type de logement",
                                 ["Tous"] + list(TYPES_FR.values()),
                                 default="Tous", label_visibility="collapsed")
    if choix in (None, "Tous"):
        table = par_ville.copy()
    else:
        table = ville_type[ville_type["type_fr"] == choix].copy()
    table = table.sort_values("indice_qp", ascending=False).reset_index(drop=True)

    for debut in (0, 5):
        cols = st.columns(5)
        for i, col in enumerate(cols):
            k = debut + i
            if k < len(table):
                l = table.iloc[k]
                carte(col, k + 1, VILLES_FR[l["city"]],
                      f'{PAYS[l["city"]]}<br>{fr(l["nb_logements"])} logements', l["indice_qp"],
                      l["prix_median_personne"], l["note_moyenne"], l["city"])

    st.write("")
    gauche, droite = st.columns(2)

    # Carte du monde
    with gauche:
        st.markdown('<div class="sous">Carte du rapport qualité-prix</div>', unsafe_allow_html=True)
        carte_df = table[["city", "indice_qp"]].copy()
        carte_df["lat"] = carte_df["city"].map(lambda c: COORD[c][0])
        carte_df["lon"] = carte_df["city"].map(lambda c: COORD[c][1])
        carte_df["taille"] = carte_df["indice_qp"] * 90000
        carte_df["couleur"] = degrade(len(carte_df))   # du meilleur (foncé) au moins bon (clair)
        st.map(carte_df, latitude="lat", longitude="lon", size="taille",
               color="couleur", zoom=0.3, height=420)
        st.markdown('<div class="aide">Plus la bulle est grande, meilleur est le rapport qualité-prix.</div>',
                    unsafe_allow_html=True)

    # Prix moyen et prix médian par nuit (recommandation de la prof)
    with droite:
        if devise == "Locale":          # monnaies différentes : on compare en dollars
            facteur, symb = 1.0, "$"
        else:
            facteur = devises.loc[devise, "taux_depuis_usd"]
            symb = devises.loc[devise, "symbole"]
        st.markdown(f'<div class="sous">Prix moyen et prix médian par nuit ({symb})</div>',
                    unsafe_allow_html=True)
        prix_df = par_ville.melt(id_vars="city", value_vars=["prix_moyen", "prix_median"],
                                 var_name="mesure", value_name="prix")
        prix_df["prix"] = (prix_df["prix"] * facteur).round(2)
        prix_df["mesure"] = prix_df["mesure"].map({"prix_moyen": "Prix moyen",
                                                   "prix_median": "Prix médian"})
        prix_df["ville"] = prix_df["city"].map(VILLES_FR)
        ordre = (par_ville.sort_values("prix_moyen", ascending=False)["city"]
                 .map(VILLES_FR).tolist())
        graphe = (alt.Chart(prix_df)
                  .mark_bar(cornerRadiusEnd=5, height=13)
                  .encode(x=alt.X("prix:Q", title=f"Prix par nuit ({symb})"),
                          y=alt.Y("ville:N", sort=ordre, title=None),
                          yOffset=alt.YOffset("mesure:N", sort=["Prix moyen", "Prix médian"]),
                          color=alt.Color("mesure:N", title=None,
                                          scale=alt.Scale(domain=["Prix moyen", "Prix médian"],
                                                          range=["#C9A66B", BLEU]),
                                          legend=alt.Legend(orient="top")),
                          tooltip=[alt.Tooltip("ville:N", title="Ville"),
                                   alt.Tooltip("mesure:N", title="Mesure"),
                                   alt.Tooltip("prix:Q", title=f"Prix ({symb})")])
                  .properties(height=420))
        st.altair_chart(grand(graphe), width="stretch")

# ======================= PAGE QUARTIERS =======================
def page_quartiers():
    titre_section("Meilleurs quartiers")
    a, b = st.columns(2)
    villes_tri = sorted(par_ville["city"], key=lambda c: VILLES_FR[c])
    ville = a.selectbox("Ville", villes_tri, format_func=lambda c: VILLES_FR[c])
    types_dispo = [t for t in TYPES_FR.values()
                   if t in set(quartiers.loc[quartiers["city"] == ville, "type_fr"])]
    choix_type = b.selectbox("Type de logement", types_dispo)

    ligne = ville_type[(ville_type["city"] == ville) &
                       (ville_type["type_fr"] == choix_type)].iloc[0]
    top = (quartiers[(quartiers["city"] == ville) & (quartiers["type_fr"] == choix_type)]
           .sort_values("rang").head(10))

    c1, c2 = st.columns(2)
    kpi(c1, prix(ligne["prix_median_personne"], ville),
        f"prix médian par personne à {VILLES_FR[ville]}")
    kpi(c2, f'{fr(ligne["note_moyenne"], 1)} / 100', f"note moyenne à {VILLES_FR[ville]}")
    st.write("")

    podium = st.columns([1, 2, 2, 2, 1])[1:4]
    for i in range(min(3, len(top))):
        q = top.iloc[i]
        carte(podium[i], i + 1, q["neighbourhood"], f'{fr(q["nb_logements"])} logements',
              q["indice_qp"], q["prix_median_personne"], q["note_moyenne"], ville)

    graphe = (alt.Chart(top)
              .mark_bar(cornerRadiusEnd=6, height=24)
              .encode(x=alt.X("indice_qp:Q", title="Indice qualité-prix"),
                      y=alt.Y("neighbourhood:N", sort="-x", title=None),
                      color=alt.Color("indice_qp:Q", legend=None,
                                      scale=alt.Scale(range=[CLAIR, BLEU])),
                      tooltip=[alt.Tooltip("neighbourhood:N", title="Quartier"),
                               alt.Tooltip("indice_qp:Q", title="Indice"),
                               alt.Tooltip("prix_median_personne:Q", title="$ / personne (dollars)"),
                               alt.Tooltip("note_moyenne:Q", title="Note")])
              .properties(height=380, title="Top 10 des quartiers"))
    st.altair_chart(grand(graphe).configure_title(fontSize=19, anchor="start"), width="stretch")

# ======================= PAGE AVIS =======================
def page_avis():
    titre_section("Évolution des avis")
    total = avis_annee.groupby("annee", as_index=False)["nb_avis"].sum()

    villes_tri = sorted(avis_annee["city"].unique(), key=lambda c: VILLES_FR[c])
    choix_villes = st.pills("Comparer des villes", villes_tri, selection_mode="multi",
                            format_func=lambda c: VILLES_FR[c])
    if choix_villes:
        av = avis_annee[avis_annee["city"].isin(choix_villes)].copy()
        av["serie"] = av["city"].map(VILLES_FR)
        couleur = alt.Color("serie:N", title=None,
                            scale=alt.Scale(range=[BLEU, "#C9A66B", "#5B7BB0", "#B5651D", "#7A9E7E",
                                                   "#8E6C8A", "#D4A5A5", "#3F6E8C", "#A3A86B", "#6B5B4B"]))
    else:
        av = total.assign(serie="10 villes")
        couleur = alt.value(BLEU)

    graphe = (alt.Chart(av[av["annee"] <= 2020])
              .mark_line(point=True, strokeWidth=3)
              .encode(x=alt.X("annee:O", title=None),
                      y=alt.Y("nb_avis:Q", title="Nombre d'avis par an", axis=alt.Axis(format="~s")),
                      color=couleur,
                      tooltip=[alt.Tooltip("serie:N", title="Ville"),
                               alt.Tooltip("annee:O", title="Année"),
                               alt.Tooltip("nb_avis:Q", title="Avis", format=",")])
              .properties(height=420))
    if not choix_villes:
        aire = (alt.Chart(av[av["annee"] <= 2020])
                .mark_area(line=False, interpolate="monotone",
                           color=alt.Gradient(gradient="linear", x1=1, x2=1, y1=1, y2=0,
                                              stops=[alt.GradientStop(color="#FFFFFF", offset=0),
                                                     alt.GradientStop(color="#C9A66B", offset=0.45),
                                                     alt.GradientStop(color=BLEU, offset=1)]))
                .encode(x="annee:O", y="nb_avis:Q"))
        graphe = aire + graphe.mark_line(point=alt.OverlayMarkDef(color=BLEU, size=70),
                                         strokeWidth=3, interpolate="monotone")
    st.altair_chart(grand(graphe), width="stretch")


# ---------- Navigation : un menu de pages en haut ----------
navigation = st.navigation([st.Page(page_villes, title="Villes", url_path="villes", default=True),
                            st.Page(page_quartiers, title="Quartiers", url_path="quartiers"),
                            st.Page(page_avis, title="Avis", url_path="avis")],
                           position="top")
navigation.run()