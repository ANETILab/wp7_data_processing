path = "."
city = "budapest"
version ="260802"
# %x(osmium extract -s smart --polygon #{path}/boundary.geojson #{path}/#{pbf} -o #{path}/#{city}-#{version}.osm.pbf)
# %x(osmium tags-filter -o #{path}/crossings.xml #{path}/#{city}-#{version}.osm.pbf nwr/footway=crossing --overwrite)
# %x(osmium export #{path}/crossings.xml -o #{path}/crossings.geojson --attributes type,id --geometry-types linestring --overwrite)
# File.delete "#{path}/crossings.xml"
["motorway", "trunk", "primary", "secondary", "tertiary", "residential", "living_street", "pedestrian", "unclassified"].each do |type|
    %x(osmium tags-filter -o #{path}/#{type}.xml #{path}/#{city}-#{version}.osm.pbf nwr/highway=#{type},#{type}_link --overwrite)
end
%x(osmium merge *.xml -o roads.osm.pbf)
