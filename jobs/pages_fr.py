

import sys

from pyspark import SparkConf, SparkContext

PROJETS = {"fr", "fr.m"}  # Wikipédia FR desktop + mobile


def parser(ligne):
    
    champs = ligne.split(" ")
    if len(champs) != 4:
        return []
    projet, page, vues, _ = champs
    if projet not in PROJETS or page == "-" or ":" in page:
        return []
    try:
        return [(page, int(vues))]
    except ValueError:
        return []


def nb_mots(titre):
    
    return len([m for m in titre.split("_") if m]) or 1


def main():
    if len(sys.argv) != 2:
        sys.exit("usage : pages_fr.py AAAAMMJJ   (ex. 20261101)")
    jour = sys.argv[1]
    chemin = f"/work/data/pageviews/{jour}/pageviews-{jour}-*.gz"

    sc = SparkContext(conf=SparkConf().setAppName(f"crunch-pages-fr-{jour}"))
    sc.setLogLevel("WARN")

   
    lignes = sc.textFile(chemin).flatMap(parser)

    vues_par_page = lignes.reduceByKey(lambda a, b: a + b).cache()

    
    q1 = vues_par_page.count()

  
    q2 = vues_par_page.map(lambda kv: kv[1]).sum()

    
    q3 = vues_par_page.takeOrdered(10, key=lambda kv: -kv[1])

   
    q4 = (vues_par_page
          .map(lambda kv: (nb_mots(kv[0]), kv[1]))
          .reduceByKey(lambda a, b: a + b)
          .sortByKey()
          .collect())

    print(f"\n Wikipédia FR, jour {jour} ")
    print(f" pages distinctes : {q1:,}".replace(",", " "))
    print(f" vues au total    : {q2:,}".replace(",", " "))
    print(" top 10 des articles :")
    for rang, (page, vues) in enumerate(q3, 1):
        print(f"  {rang:>2}. {page:<50} {vues:>12,}".replace(",", " "))
    print(" vues par nombre de mots du titre :")
    for mots, vues in q4:
        print(f"  {mots:>3} mot(s) : {vues:>14,}".replace(",", " "))

    sc.stop()


if __name__ == "__main__":
    main()
