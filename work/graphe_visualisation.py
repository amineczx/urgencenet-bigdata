# UrgenceNet.ma | Jalon 2 - Partie 6 : visualisation du sous-graphe des transferts (NetworkX + Matplotlib)
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
import pandas as pd

aretes = pd.read_csv("sous_graphe_transferts.csv")
sommets = pd.read_csv("sous_graphe_sommets.csv").set_index("facility_id")
# Sous-graphe lisible : les transferts les plus fréquents (poids >= 4)
aretes = aretes[aretes["poids"] >= 4]
g = nx.DiGraph()
for _, r in aretes.iterrows():
    g.add_edge(r["src"], r["dst"], poids=r["poids"])
couleurs = {"GHT-Atlantique": "#1f77b4", "GHT-Nord": "#d95f02", "GHT-Sud": "#2ca02c"}
pos = nx.spring_layout(g, seed=7, k=0.9, weight=None)
plt.figure(figsize=(12, 8))
nx.draw_networkx_edges(g, pos, width=[0.5 + d["poids"] / 6 for _, _, d in g.edges(data=True)], alpha=0.35,
                       edge_color="#555555", arrows=True, arrowsize=9, connectionstyle="arc3,rad=0.08")
nx.draw_networkx_nodes(g, pos, node_size=[300 + 900 * (sommets.loc[n, "pagerank"] - 0.9) for n in g.nodes],
                       node_color=[couleurs[sommets.loc[n, "hospital_group"]] for n in g.nodes], edgecolors="white")
nx.draw_networkx_labels(g, pos, labels={n: n.replace("F-", "") for n in g.nodes}, font_size=8, font_color="white")
for groupe, c in couleurs.items():
    plt.scatter([], [], c=c, label=groupe, s=80)
plt.legend(title="Groupe hospitalier", loc="lower left")
plt.title(f"Transferts entre établissements (≥ 4 patients) : {g.number_of_nodes()} établissements, {g.number_of_edges()} liens\n"
          "Taille du sommet = PageRank, épaisseur du lien = nombre de patients transférés")
plt.axis("off")
plt.tight_layout()
plt.savefig("sous_graphe_transferts.png", dpi=130)
print("Image écrite : sous_graphe_transferts.png |", g.number_of_nodes(), "sommets,", g.number_of_edges(), "arêtes")
